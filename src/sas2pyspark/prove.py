"""Runs the original and the converted program on the same data and compares every row.

The original runs in the reference engine, the conversion in Spark. If they differ, the data is
cut down until only the rows are left that are needed to show the difference.
"""

from __future__ import annotations

import datetime as dt
import math
import random
import types
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

from .compiler import Converted, convert
from .data import Maker, sizes
from .engine import Engine, SasError, Table
from .errors import Unsupported
from .functions import to_date
from .inputs import inputs_of, is_date
from .layout import Columns
from .parser import parse
from .tree import Step

Rows = list[tuple]


@dataclass
class Difference:
    """The smallest input found for which the two programs disagree."""

    table: str
    missing: Rows  # rows SAS makes and Spark does not
    extra: Rows  # rows Spark makes and SAS does not
    columns: list[str]
    inputs: dict[str, Table]
    error: str = ""
    expected: Rows = field(default_factory=list)  # everything SAS makes
    got: Rows = field(default_factory=list)  # everything Spark makes


@dataclass
class Proof:
    trials: int = 0
    rows_in: int = 0
    rows_compared: int = 0
    refused: Counter = field(default_factory=Counter)  # data that the reference engine cannot run, and why
    difference: Difference | None = None

    @property
    def holds(self) -> bool:
        return self.difference is None and self.rows_compared > 0


def load(code: str):
    """The converted source as a module."""
    module = types.ModuleType("converted")
    exec(compile(code, "converted.py", "exec"), module.__dict__)
    return module


def to_spark(spark: SparkSession, table: Table, seed: int) -> DataFrame:
    """A table as it would be in a lake: missing text is NULL, dates are dates, and the rows come in
    random order from several partitions. Their order in SAS is only in `_seq`, so a conversion that
    relies on luck is caught."""
    fields, rows = [], []
    dates = {n for n, c in table.columns.items() if is_date(c.format)}
    for n, c in table.columns.items():
        fields.append(
            T.StructField(n, T.StringType() if c.is_text else T.DateType() if n in dates else T.DoubleType())
        )
    for i, r in enumerate(table.rows):
        rows.append(
            (*[to_date(r[n]) if n in dates else None if r[n] == "" else r[n] for n in table.columns], i)
        )
    random.Random(seed).shuffle(rows)
    return spark.createDataFrame(
        rows, T.StructType([*fields, T.StructField("_seq", T.LongType())])
    ).repartition(3)


def sas_rows(table: Table, columns: Columns) -> Rows:
    """The rows of the reference engine. A column that PROC TRANSPOSE did not make, because its value
    was not in the data, counts as empty."""
    out = []
    for r in table.rows:
        row = []
        for n, c in columns.items():
            v = r.get(n, "" if c.is_text else None)
            row.append(to_date(v) if is_date(c.format) else v)
        out.append(tuple(row))
    return out


def _rounded(v):
    if isinstance(v, float):
        return 0.0 if v == 0 or abs(v) < 1e-12 else float(f"{v:.9g}")
    return v


def _close(a: tuple, b: tuple) -> bool:
    return all(
        math.isclose(x, y, rel_tol=1e-9, abs_tol=1e-9)
        if isinstance(x, float) and isinstance(y, float)
        else x == y
        for x, y in zip(a, b, strict=True)
    )


def compare(expected: Rows, got: Rows) -> tuple[Rows, Rows]:
    """Rows on one side only. The order does not count, and numbers may differ in the 10th digit."""
    waiting: dict[tuple, list[tuple]] = {}
    for row in got:
        waiting.setdefault(tuple(map(_rounded, row)), []).append(row)
    missing = []
    for row in expected:
        if same := waiting.get(tuple(map(_rounded, row))):
            same.pop()
        else:
            missing.append(row)
    extra = [row for rows in waiting.values() for row in rows]
    for row in list(missing):  # rounding can put two nearly equal numbers on different sides
        for other in extra:
            if _close(row, other):
                missing.remove(row)
                extra.remove(other)
                break
    return missing, extra


class Prover:
    def __init__(self, spark: SparkSession, steps: list[Step], converted: Converted, code: str | None = None):
        self.spark, self.converted = spark, converted
        # The original runs without the steps that are still open. Nothing that needs them is compared.
        problems = [p.problem for p in converted.pieces] or [None] * len(steps)
        self.steps = [s for s, problem in zip(steps, problems, strict=True) if problem is None]
        self.module = load(code or converted.code)
        self.maker = Maker(steps, converted.inputs)

    def check(self, tables: dict[str, Table], seed: int = 0) -> tuple[Difference | None, int]:
        """One run of both programs. Returns the first difference and how many rows were compared."""
        expected = Engine(tables).run(self.steps)
        names = list(self.converted.tables)
        try:
            results = self.module.run({n: to_spark(self.spark, t, seed) for n, t in tables.items()})
            with ThreadPoolExecutor(4) as pool:
                got = dict(
                    zip(
                        names,
                        pool.map(lambda n: [tuple(r) for r in results[n].collect()], names),
                        strict=True,
                    )
                )
        except Exception as e:  # whatever goes wrong in Spark is a finding, not a crash of the prover
            return Difference("", [], [], [], tables, _short(e)), 0
        count = 0
        for name in names:
            columns = self.converted.tables[name]
            wanted = sas_rows(expected[name], columns)
            missing, extra = compare(wanted, got[name])
            if missing or extra:
                return Difference(name, missing, extra, list(columns), tables, "", wanted, got[name]), count
            count += len(got[name])
        return None, count

    def prove(self, trials: int = 25, seed: int = 1) -> Proof:
        proof = Proof()
        for i, rows in enumerate(sizes(trials)):
            tables = self.maker.tables(seed * 1000 + i, rows)
            try:
                difference, compared = self.check(tables, i)
            except (SasError, Unsupported) as e:
                proof.refused[str(e)] += 1
                continue
            proof.trials += 1
            proof.rows_in += sum(len(t.rows) for t in tables.values())
            proof.rows_compared += compared
            if difference:
                proof.difference = self.shrink(difference, i)
                break
        return proof

    def any_difference(self, tables: dict[str, Table], seed: int) -> Difference | None:
        """Tries a few row orders, because some mistakes only show for some of them."""
        for shuffle in range(seed, seed + 3):
            try:
                difference, _ = self.check(tables, shuffle)
            except (SasError, Unsupported):
                return None
            if difference:
                return difference
        return None

    def shrink(self, found: Difference, seed: int, limit: int = 120) -> Difference:
        """Leaves out rows as long as the two programs still disagree."""
        best, tries = found, 0
        changed = True
        while changed and tries < limit:
            changed = False
            for name in best.inputs:
                size = max(1, len(best.inputs[name].rows) // 2)
                while size and tries < limit:
                    start = 0
                    while start < len(best.inputs[name].rows) and tries < limit:
                        rows = best.inputs[name].rows
                        fewer = dict(best.inputs)
                        fewer[name] = Table(best.inputs[name].columns, rows[:start] + rows[start + size :])
                        tries += 1
                        difference = self.any_difference(fewer, seed)
                        if difference and bool(difference.error) == bool(found.error):
                            best, changed = difference, True
                        else:
                            start += size
                    size //= 2
        return best


def _short(e: Exception) -> str:
    lines = [x for x in str(e).splitlines() if x.strip()]
    return f"{type(e).__name__}: {' '.join(lines[:2])[:300]}"


def prove(
    spark: SparkSession, source: str, trials: int = 25, seed: int = 1, given: dict[int, str] | None = None
) -> Proof:
    """Converts a program and proves everything in it that is converted."""
    return Prover(spark, parse(source), convert(source, given, only_done=True)).prove(trials, seed)


def prove_other(
    spark: SparkSession, source: str, code: str, tables: list[str], trials: int = 25, seed: int = 1
) -> Proof:
    """Proves PySpark code from somewhere else against a SAS program. Only `tables` are compared."""
    steps, inputs = parse(source), inputs_of(source)
    known = Engine(Maker(steps, inputs).tables(seed, 80)).run(steps)
    converted = Converted("", [], inputs, {n: known[n].columns for n in tables})
    return Prover(spark, steps, converted, code).prove(trials, seed)


def shown(rows: Rows, columns: list[str], marked: Rows = ()) -> str:
    """Rows as a small text table. `marked` rows get an arrow."""
    cells = [columns, *[[cell(v) for v in row] for row in rows]]
    widths = [max(len(r[i]) for r in cells) for i in range(len(columns))]
    left = list(marked)
    out = []
    for number, r in enumerate(cells):
        arrow = "  "
        if number and rows[number - 1] in left:
            left.remove(rows[number - 1])
            arrow = "> "
        out.append((arrow + "  ".join(v.ljust(w) for v, w in zip(r, widths, strict=True))).rstrip())
    return "\n".join(out)


def cell(v) -> str:
    if v is None:
        return "."
    if isinstance(v, float):
        return f"{v:g}" if v == round(v, 4) and abs(v) < 1e6 else repr(v)
    return v.isoformat() if isinstance(v, dt.date) else repr(v)


def in_order(rows: Rows) -> Rows:
    return sorted(rows, key=lambda r: [(v is not None, str(type(v)), v if v is not None else 0) for v in r])


def explain(d: Difference, limit: int = 12) -> str:
    """The difference in words, with the data that shows it."""
    out = [f"With this input, the two programs disagree{f' on {d.table}' if d.table else ''}:"]
    for name, t in d.inputs.items():
        rows = [
            tuple(to_date(r[n]) if is_date(c.format) else r[n] for n, c in t.columns.items()) for r in t.rows
        ]
        out += ["", f"{name}:" if rows else f"{name}: no rows"]
        out += [shown(rows[:limit], list(t.columns))] if rows else []
    if d.error:
        return "\n".join([*out, "", f"Spark stops with: {d.error}"])
    for who, rows, marked in (("SAS", d.expected, d.missing), ("Spark", d.got, d.extra)):
        rows = in_order(rows)
        few = rows if len(rows) <= limit else in_order(marked)[:limit]
        out += ["", f"{who} makes {d.table}:" if few else f"{who} makes no rows in {d.table}."]
        out += [shown(few, d.columns, marked)] if few else []
    return "\n".join(out)
