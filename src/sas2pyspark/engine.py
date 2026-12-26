"""The reference engine: runs a SAS program in plain Python, one row at a time.

It is slow and simple on purpose. It follows the rules in the SAS documentation literally, so
the converted program can be compared with something that does not share its shortcuts.
"""

from __future__ import annotations

import csv
import itertools
import math
from dataclasses import dataclass, field

from . import functions as fn
from .errors import Unsupported
from .layout import Column, Columns, after_options, check_group_names, layout, width, writes
from .tree import (
    AddTo,
    Agg,
    Assign,
    Binary,
    Call,
    Case,
    Dataset,
    DataStep,
    Delete,
    Edge,
    Expr,
    Format,
    If,
    In,
    Item,
    KeepOnlyIf,
    Loop,
    Means,
    Num,
    Output,
    Select,
    Skipped,
    Sort,
    Step,
    Str,
    Transpose,
    Unary,
    Unread,
    ValueFormat,
    Var,
    While,
    walk,
)  # fmt: skip


class SasError(Exception):
    """The program itself is wrong, for example when BY data is not sorted."""


class Unclear(SasError):
    """The documentation does not say clearly what SAS does here, so the engine does not guess."""


@dataclass
class Table:
    columns: Columns
    rows: list[dict] = field(default_factory=list)


class _NextRow(Exception):
    pass


def order_key(v) -> tuple:
    """Missing comes before every number, and missing text is just the shortest text."""
    if v is None:
        return (0, 0.0)
    return (1, v)


def compare(op: str, a, b) -> bool:
    if isinstance(a, str) != isinstance(b, str):
        raise Unsupported("comparing text with a number")
    x, y = (a.rstrip(" "), b.rstrip(" ")) if isinstance(a, str) else (order_key(a), order_key(b))
    return {"=": x == y, "^=": x != y, "<": x < y, "<=": x <= y, ">": x > y, ">=": x >= y}[op]


def true(v) -> bool:
    if isinstance(v, str):
        raise Unsupported("using text as a condition")
    return v is not None and v != 0


class Engine:
    def __init__(self, tables: dict[str, Table]):
        self.tables = dict(tables)
        self.formats: dict[str, ValueFormat] = {}
        self.steps_run = 0

    def run(self, steps: list[Step]) -> dict[str, Table]:
        for step in steps:
            match step:
                case DataStep():
                    self.data_step(step)
                case Sort():
                    self.sort(step)
                case Means():
                    self.means(step)
                case Transpose():
                    self.transpose(step)
                case Select():
                    self.select(step)
                case ValueFormat():
                    self.formats[step.name] = step
                case Skipped():
                    pass
                case Unread():
                    raise step.problem
        return self.tables

    # ---- expressions -----------------------------------------------------------------------
    def value(self, x: Expr, row: dict):
        match x:
            case Num(v) | Str(v):
                return v
            case Var(name, _):
                v = row[name]
                return v.ljust(self.fields[name].length) if isinstance(v, str) else v
            case Edge(which, name):
                return float(row[f"{which}.{name}"])
            case Item():
                return self.value(Var(self.element(x, row)), row)
            case Unary("not", a):
                return float(not true(self.value(a, row)))
            case Unary(_, a):
                v = self.value(a, row)
                return None if v is None else -v
            case Binary("and", a, b):
                return float(true(self.value(a, row)) and true(self.value(b, row)))
            case Binary("or", a, b):
                return float(true(self.value(a, row)) or true(self.value(b, row)))
            case Binary("||", a, b):
                parts = [self.value(a, row), self.value(b, row)]
                if not all(isinstance(p, str) for p in parts):
                    raise Unsupported("joining a number with ||")
                return "".join(parts)
            case Binary(op, a, b) if op in ("+", "-", "*", "/", "**"):
                return self.arithmetic(op, self.value(a, row), self.value(b, row))
            case Binary(op, a, b):
                return float(compare(op, self.value(a, row), self.value(b, row)))
            case In(a, values):
                v = self.value(a, row)
                return float(any(compare("=", v, self.value(b, row)) for b in values))
            case Case(whens, other):
                for condition, result in whens:
                    if true(self.value(condition, row)):
                        return self.value(result, row)
                return self.value(other, row) if other else None
            case Call("put", (a, Format(fmt))):
                return fn.put(self.value(a, row), fmt, self.formats, width(fmt, self.formats))
            case Call("input", (a, Format(fmt))):
                return fn.read(self.value(a, row), fmt)
            case Call("lag", (a,)):
                # LAG does not look at the previous row. It returns the value from the last time
                # this very call was executed, which is different inside an IF.
                now = self.value(a, row)
                before = self.lags.get(id(x), "" if isinstance(now, str) else None)
                self.lags[id(x)] = now
                return before
            case Call(name, args):
                if name in ("today", "date", "datetime", "time", "ranuni", "rand"):
                    raise Unsupported(f"{name.upper()}() gives another answer every time")
                if name not in fn.FUNCTIONS:
                    raise Unsupported(f"the function {name.upper()}")
                return fn.FUNCTIONS[name](*[self.value(a, row) for a in args])
        raise Unsupported(f"{type(x).__name__} in an expression")

    @staticmethod
    def arithmetic(op: str, a, b):
        if isinstance(a, str) or isinstance(b, str):
            raise Unsupported("arithmetic with text")
        if a is None or b is None:
            return None
        if op == "/":
            return None if b == 0 else a / b
        if op == "**":
            try:
                result = a**b
            except (ZeroDivisionError, OverflowError):
                return None
            return None if isinstance(result, complex) else float(result)
        return a + b if op == "+" else a - b if op == "-" else a * b

    def element(self, x: Item, row: dict) -> str:
        n = self.value(x.index, row)
        members = self.arrays[x.array]
        if n is None or not 1 <= n <= len(members):
            raise SasError(f"array subscript out of range in {x.array}")
        return members[int(n) - 1]

    # ---- DATA step -------------------------------------------------------------------------
    def data_step(self, step: DataStep) -> None:
        plan = layout(step, {n: t.columns for n, t in self.tables.items()}, self.formats)
        self.fields, self.arrays, self.lags = plan.columns, step.arrays, {}
        self.results = {name: Table(columns) for name, columns in plan.outputs.items()}
        self.names = plan.source_names
        blank = {n: "" if c.is_text else None for n, c in plan.columns.items()}
        row = dict(blank) | dict.fromkeys(plan.temporary, 0.0)
        for name, start in step.retain.items():
            if start is not None:
                self.store(row, name, self.value(start, row))
        for s in _added(step):
            if s not in step.retain:
                row[s] = 0.0  # the sum statement starts at zero, a plain RETAIN starts missing
        from_input = set().union(*plan.from_input) if plan.from_input else set()
        implicit = not writes(step)

        for n, (fresh, incoming) in enumerate(self.rows_in(step), start=1):
            row["_n_"] = float(n)
            for name in plan.columns:
                # What the program calculates starts missing on every row. What it reads stays
                # until it is read again, so a change to it can carry on into the next rows.
                if fresh if name in from_input else name not in plan.retained:
                    row[name] = blank[name]
            row.update(incoming)
            try:
                self.execute(step.body, row)
                if implicit:
                    self.write(list(self.results), row)
            except _NextRow:
                continue
        self.tables.update(self.results)

    def rows_in(self, step: DataStep):
        """What SET or MERGE reads for each row: (start with empty variables?, what is read)."""
        if step.how == "none":
            yield True, {}
            return
        if step.how == "file":
            yield from ((True, r) for r in read_file(step, self.fields))
            return
        parts: list[list[dict]] = []
        for d in step.inputs:
            table = self.tables[d.name]
            columns = after_options(table.columns, d)
            backwards = {new: old for old, new in d.rename.items()}
            rows = [r for r in table.rows if d.where is None or true(self.value(d.where, r))]
            rows = [{n: r[backwards.get(n, n)] for n in columns} for r in rows]
            parts.append([r for r in rows if step.where is None or true(self.value(step.where, r))])
        found = list(self.merged(step, parts) if step.how == "merge" else self.stacked(step, parts))
        for i, (fresh, incoming) in enumerate(found):
            if step.end:
                incoming[step.end] = float(i == len(found) - 1)
            yield fresh, incoming

    def by_values(self, step: DataStep, r: dict) -> list:
        return [r[name] for name, _ in step.by]

    def by_key(self, step: DataStep, r: dict) -> tuple:
        return tuple(_Reversed(order_key(r[n])) if down else order_key(r[n]) for n, down in step.by)

    def check_sorted(self, step: DataStep, part: list[dict], name: str) -> None:
        keys = [self.by_key(step, r) for r in part]
        if any(b < a for a, b in itertools.pairwise(keys)):
            raise SasError(f"{name} is not sorted by {' '.join(n for n, _ in step.by)}")

    def stacked(self, step: DataStep, parts: list[list[dict]]):
        rows = [(i, r) for i, part in enumerate(parts) for r in part]
        if step.by:
            for d, part in zip(step.inputs, parts, strict=True):
                self.check_sorted(step, part, d.name)
            rows.sort(key=lambda pair: (self.by_key(step, pair[1]), pair[0]))
        flags = [d.flag for d in step.inputs]
        source = None
        for position, (i, r) in enumerate(rows):
            incoming = {**r, **{f: float(k == i) for k, f in enumerate(flags) if f}}
            fresh = i != source
            source = i
            if step.by:
                now = self.by_values(step, r)
                before = self.by_values(step, rows[position - 1][1]) if position else None
                after = self.by_values(step, rows[position + 1][1]) if position + 1 < len(rows) else None
                self.edges(step, incoming, now, before, after)
                fresh = fresh or before != now
            yield fresh, incoming

    def edges(
        self, step: DataStep, incoming: dict, now: list, before: list | None, after: list | None
    ) -> None:
        """first.b is also set when an earlier BY variable changes."""
        for i, (name, _) in enumerate(step.by):
            incoming[f"first.{name}"] = before is None or before[: i + 1] != now[: i + 1]
            incoming[f"last.{name}"] = after is None or after[: i + 1] != now[: i + 1]

    def merged(self, step: DataStep, parts: list[list[dict]]):
        """MERGE walks through the matching rows of each data set side by side. It never makes all
        combinations: when one side runs out, its last values simply stay."""
        if not step.by:
            raise Unsupported("MERGE without BY", step.line)
        groups: dict[tuple, list[list[dict]]] = {}
        for i, (d, part) in enumerate(zip(step.inputs, parts, strict=True)):
            self.check_sorted(step, part, d.name)
            for r in part:
                groups.setdefault(self.by_key(step, r), [[] for _ in parts])[i].append(r)
        rows: list[tuple[bool, dict, list]] = []
        for key in sorted(groups):
            sides = groups[key]
            flags = {d.flag: float(bool(side)) for d, side in zip(step.inputs, sides, strict=True) if d.flag}
            values = self.by_values(step, next(side for side in sides if side)[0])
            for n in range(max(map(len, sides))):
                incoming = dict(flags)
                for side in sides:
                    if n < len(side):
                        incoming.update(side[n])
                rows.append((n == 0, incoming, values))
        for i, (fresh, incoming, now) in enumerate(rows):
            before = rows[i - 1][2] if i else None
            after = rows[i + 1][2] if i + 1 < len(rows) else None
            self.edges(step, incoming, now, before, after)
            yield fresh, incoming

    def store(self, row: dict, name: str, value) -> None:
        column = self.fields[name]
        if column.is_text != isinstance(value, str):
            raise Unsupported(f"automatic conversion between text and number for {name}")
        row[name] = value[: column.length].rstrip(" ") if column.is_text else value

    def execute(self, body, row: dict) -> None:
        for s in body:
            match s:
                case Assign(target, value, _):
                    name = self.element(target, row) if isinstance(target, Item) else target.name
                    self.store(row, name, self.value(value, row))
                case AddTo(name, value, _):
                    added = self.value(value, row)
                    row[name] = (row[name] or 0.0) + (added or 0.0)
                case If(condition, yes, no, _):
                    self.execute(yes if true(self.value(condition, row)) else no, row)
                case KeepOnlyIf(condition, _):
                    if not true(self.value(condition, row)):
                        raise _NextRow
                case Delete():
                    raise _NextRow
                case Output(names, _):
                    self.write(names or list(self.results), row)
                case Loop():
                    self.loop(s, row)
                case While(condition, until, inner, _):
                    turns = 0
                    while (until and turns == 0) or true(self.value(condition, row)) != until:
                        self.execute(inner, row)
                        turns += 1
                        if turns > 100_000:
                            raise SasError("a DO loop that never ends")

    def loop(self, s: Loop, row: dict) -> None:
        start, stop = self.value(s.start, row), self.value(s.stop, row)
        step = self.value(s.step, row) if s.step else 1.0
        if None in (start, stop, step) or step == 0:
            raise SasError("a DO loop with a missing limit")
        row[s.counter] = start
        while (row[s.counter] <= stop) if step > 0 else (row[s.counter] >= stop):
            self.execute(s.body, row)
            row[s.counter] += step

    def write(self, names: list[str], row: dict) -> None:
        for name in names:
            if name in self.results:
                self.results[name].rows.append({new: row[old] for new, old in self.names[name].items()})

    # ---- procedures ------------------------------------------------------------------------
    def read_in(self, d: Dataset, where: Expr | None = None) -> Table:
        """A data set through its options, as a procedure sees it."""
        if d.name not in self.tables:
            raise Unsupported(f"the data set {d.name} is used before it exists")
        table = self.tables[d.name]
        self.fields = table.columns
        columns = after_options(table.columns, d)
        backwards = {new: old for old, new in d.rename.items()}
        rows = [
            r
            for r in table.rows
            if (d.where is None or true(self.value(d.where, r)))
            and (where is None or true(self.value(where, r)))
        ]
        return Table(columns, [{n: r[backwards.get(n, n)] for n in columns} for r in rows])

    def save(self, d: Dataset, table: Table) -> None:
        columns = after_options(table.columns, d)
        backwards = {new: old for old, new in d.rename.items()}
        self.tables[d.name] = Table(
            columns, [{n: r[backwards.get(n, n)] for n in columns} for r in table.rows]
        )

    @staticmethod
    def sorted_rows(rows: list[dict], by: list[tuple[str, bool]]) -> list[dict]:
        for name, down in reversed(by):  # a stable sort from the last key to the first
            rows = sorted(rows, key=lambda r: order_key(r[name]), reverse=down)
        return rows

    def sort(self, step: Sort) -> None:
        table = self.read_in(step.data)
        rows = self.sorted_rows(table.rows, step.by)
        if step.nodupkey:
            kept, last = [], object()
            for r in rows:
                key = [r[n] for n, _ in step.by]
                if key != last:
                    kept.append(r)
                last = key
            rows = kept
        self.save(step.out, Table(table.columns, rows))

    def means(self, step: Means) -> None:
        table = self.read_in(step.data, step.where)
        by = [n for n, _ in step.by]
        rows = table.rows
        if not step.missing:
            rows = [r for r in rows if all(r[c] not in (None, "") for c in step.classes)]
        kinds = range(2 ** len(step.classes))
        if step.nway:
            kinds = kinds[-1:]
        for out, stats in step.outputs:
            columns: Columns = {n: table.columns[n] for n in [*by, *step.classes]}
            columns |= {"_type_": Column(False), "_freq_": Column(False)} | {
                name: Column(False) for _, _, name in stats
            }
            result = Table(columns)
            for kind in kinds:
                used = [c for i, c in enumerate(step.classes) if kind >> (len(step.classes) - 1 - i) & 1]
                if not rows and not [*by, *used]:
                    raise Unclear("a grand total of an empty data set in PROC MEANS")
                groups: dict[tuple, list[dict]] = {}
                for r in self.sorted_rows(rows, [(n, False) for n in [*by, *used]]):
                    groups.setdefault(tuple(r[n] for n in [*by, *used]), []).append(r)
                for key, members in groups.items():
                    line = {c: "" if table.columns[c].is_text else None for c in step.classes}
                    line |= dict(zip([*by, *used], key, strict=True))
                    line |= {"_type_": float(kind), "_freq_": float(len(members))}
                    line |= {name: statistic(s, [m[v] for m in members]) for s, v, name in stats}
                    result.rows.append(line)
            self.save(out, result)

    def transpose(self, step: Transpose) -> None:
        table = self.read_in(step.data)
        by = [n for n, _ in step.by]
        taken = {*by, step.id}
        variables = step.vars or [n for n, c in table.columns.items() if not c.is_text and n not in taken]
        if any(table.columns[v].is_text for v in variables):
            raise Unsupported("PROC TRANSPOSE of text variables", step.line)
        groups: dict[tuple, list[dict]] = {}
        for r in table.rows:
            groups.setdefault(tuple(r[n] for n in by), []).append(r)
        names: list[str] = []
        lines = []
        for key, members in groups.items():
            for v in variables:
                line = dict(zip(by, key, strict=True)) | {step.name: v}
                for i, r in enumerate(members):
                    raw = fn.as_text(r[step.id]) if step.id else f"col{i + 1}"
                    name = (step.prefix + raw).lower().replace(" ", "_").replace("-", "_")
                    if name in line:
                        raise SasError(f"the ID value {raw} occurs twice in one BY group")
                    if name not in names:
                        names.append(name)
                    line[name] = r[v]
                lines.append(line)
        columns = (
            {n: table.columns[n] for n in by}
            | {step.name: Column(True, 32)}
            | {n: Column(False) for n in names}
        )
        rows = [{n: line.get(n, "" if c.is_text else None) for n, c in columns.items()} for line in lines]
        self.save(step.out, Table(columns, rows))

    # ---- PROC SQL --------------------------------------------------------------------------
    def select(self, step: Select) -> None:
        self.fields = {}
        rows, scope = self.joined(step)
        check_group_names(step, {n for names in scope.values() for n in names})
        if step.where is not None:
            rows = [r for r in rows if true(self.sql_value(step.where, [r], r, {}))]
        columns: list[tuple[Expr, str]] = []
        for x, alias in step.columns:
            if x is not None:
                columns.append((x, alias))
            else:
                columns += [(Var(n, t), n) for t, names in scope.items() if alias in (None, t) for n in names]
        seen: set[str] = set()
        columns = [(x, a) for x, a in columns if not (a in seen or seen.add(a))]

        aggregates = any(isinstance(p, Agg) for x, _ in columns for p in walk(x)) or (
            step.having is not None and any(isinstance(p, Agg) for p in walk(step.having))
        )
        grouped = aggregates or bool(step.group)
        out: list[dict] = []
        if grouped:
            keys = [columns[int(g.value) - 1][0] if isinstance(g, Num) else g for g in step.group]
            keys = [
                next(
                    (
                        x
                        for x, a in columns
                        if isinstance(k, Var)
                        and k.table in (None, "calculated")
                        and a == k.name
                        and not isinstance(x, Var)
                    ),
                    k,
                )
                for k in keys
            ]
            groups: dict[tuple, list[dict]] = {}
            for r in rows:
                groups.setdefault(tuple(self.sql_value(k, [r], r, {}) for k in keys), []).append(r)
            if not step.group and not rows:
                groups[()] = []
            for members in groups.values():
                # A column that is neither grouped nor summarised makes SAS put the summary back
                # on every row ("remerging"), where other databases refuse the query.
                every_row = any(_loose(x, keys) for x, _ in columns)
                for r in members if every_row else members[:1] or [{}]:
                    line = {}
                    for x, alias in columns:
                        line[alias] = _stored(self.sql_value(x, members, r, line))
                    if step.having is None or true(self.sql_value(step.having, members, r, line)):
                        out.append((line, r))
        else:
            for r in rows:
                line = {}
                for x, alias in columns:
                    line[alias] = _stored(self.sql_value(x, [r], r, line))
                out.append((line, r))
        for x, down in reversed(step.order):
            position = columns[int(x.value) - 1][1] if isinstance(x, Num) else None
            out.sort(
                key=lambda p: order_key(
                    p[0][position] if position else self.sql_value(x, [p[1]], p[1], p[0], True)
                ),
                reverse=down,
            )
        lines = [line for line, _ in out]
        if step.distinct:
            unique: dict[tuple, dict] = {}
            for line in lines:
                unique.setdefault(tuple(line.values()), line)
            lines = list(unique.values())
        self.tables[step.table] = Table({a: self.sql_kind(x, step) for x, a in columns}, lines)

    def joined(self, step: Select) -> tuple[list[dict], dict[str, list[str]]]:
        rows: list[dict] = [{}]
        scope: dict[str, list[str]] = {}
        self.sql_types: dict[tuple[str, str], Column] = {}
        for j in step.joins:
            table = self.read_in(j.dataset)
            right = [{(j.alias, n): v for n, v in r.items()} for r in table.rows]
            nothing = {(j.alias, n): "" if c.is_text else None for n, c in table.columns.items()}
            left_blank = {
                (t, n): "" if self.sql_types[(t, n)].is_text else None
                for t, names in scope.items()
                for n in names
            }
            scope[j.alias] = list(table.columns)
            self.sql_types |= {(j.alias, n): c for n, c in table.columns.items()}
            self.fields = {}
            if j.how == "from":
                rows = right
                continue
            combined, used = [], set()
            for a in rows:
                hits = 0
                for i, b in enumerate(right):
                    both = a | b
                    if true(self.sql_value(j.on, [both], both, {})):
                        combined.append(both)
                        used.add(i)
                        hits += 1
                if not hits and j.how in ("left", "full"):
                    combined.append(a | nothing)
            if j.how in ("right", "full"):
                combined += [left_blank | b for i, b in enumerate(right) if i not in used]
            rows = combined
        return rows, scope

    def sql_value(self, x: Expr, group: list[dict], row: dict, line: dict, by_alias: bool = False):
        """Like `value`, with table names, CALCULATED columns and summaries over a group."""
        match x:
            case Var(name, "calculated"):
                return line[name]
            case Var(name, None) if by_alias and name in line:
                return line[name]
            case Var(name, table):
                hits = [k for k in row if k[1] == name and table in (None, k[0])]
                if not hits and name in line:
                    return line[name]
                if len({row[k] for k in hits}) > 1 and table is None:
                    raise SasError(f"the column {name} is in more than one table")
                if not hits:
                    raise SasError(f"there is no column {table + '.' if table else ''}{name}")
                v = row[hits[0]]
                return v.ljust(self.sql_types[hits[0]].length) if isinstance(v, str) else v
            case Agg(name, None, _):
                return float(len(group))
            case Agg(name, inner, distinct):
                values = [self.sql_value(inner, [r], r, {}) for r in group]
                present = [v for v in map(_stored, values) if v not in (None, "")]
                if distinct:
                    present = list(dict.fromkeys(present))
                if name == "count":
                    return float(len(present))
                result = statistic(name, present)
                return "" if result is None and values and isinstance(values[0], str) else result
            case Num() | Str():
                return x.value
        fixed = _rebuild(x, lambda part: _constant(self.sql_value(part, group, row, line, by_alias)))
        return self.value(fixed, {})

    def sql_kind(self, x: Expr, step: Select) -> Column:
        from .layout import kind

        match x:
            case Var(name, table) if table != "calculated":
                hits = [c for (t, n), c in self.sql_types.items() if n == name and table in (None, t)]
                return hits[0] if hits else Column(False)
            case Var(name, _):
                return next(self.sql_kind(y, step) for y, a in step.columns if a == name)
            case Agg(name, inner, _):
                return self.sql_kind(inner, step) if name in ("min", "max") else Column(False)
        flat = {n: c for (_, n), c in self.sql_types.items()}
        return kind(x, flat, self.formats)


def statistic(name: str, values: list):
    present = [v for v in values if v is not None and v != ""]
    match name:
        case "n":
            return float(len(present))
        case "nmiss":
            return float(len(values) - len(present))
        case "sum":
            return math.fsum(present) if present else None
        case "mean":
            return math.fsum(present) / len(present) if present else None
        case "min" | "max":
            if not present:
                return None
            return (min if name == "min" else max)(present)
        case "std":
            if len(present) < 2:
                return None
            mean = math.fsum(present) / len(present)
            return math.sqrt(math.fsum((v - mean) ** 2 for v in present) / (len(present) - 1))
    raise Unsupported(f"the statistic {name.upper()}")


def read_file(step: DataStep, fields: Columns) -> list[dict]:
    """INFILE and INPUT for a delimited file."""
    options = step.file
    skip = int(options.get("firstobs", "1")) - 1
    delimiter = options.get("dlm", options.get("delimiter", "," if "dsd" in options else " "))
    rows = []
    with open(options["path"], newline="", encoding="utf-8") as f:
        for cells in itertools.islice(csv.reader(f, delimiter=delimiter), skip, None):
            row = {}
            for i, (name, is_text, informat) in enumerate(step.fields):
                cell = cells[i] if i < len(cells) else ""
                if is_text:
                    row[name] = cell.strip(" ")[: fields[name].length].rstrip(" ")
                else:
                    row[name] = fn.read(cell, informat or "best.")
            rows.append(row)
    return rows


def _added(step: DataStep) -> set[str]:
    from .tree import statements

    return {s.target for s in statements(step.body) if isinstance(s, AddTo)}


def _stored(v):
    return v.rstrip(" ") if isinstance(v, str) else v


def _constant(v) -> Expr:
    return Str(v) if isinstance(v, str) else Num(v)


def _rebuild(x: Expr, solve) -> Expr:
    """The same expression with its direct parts already worked out."""
    match x:
        case Unary(op, a):
            return Unary(op, solve(a))
        case Binary(op, a, b):
            return Binary(op, solve(a), solve(b))
        case In(a, values):
            return In(solve(a), tuple(solve(v) for v in values))
        case Call(name, args):
            return Call(name, tuple(a if isinstance(a, Format) else solve(a) for a in args))
        case Case(whens, other):
            for condition, result in whens:
                if true(solve(condition).value):
                    return solve(result)
            return solve(other) if other else Num(None)
    raise Unsupported(f"{type(x).__name__} in PROC SQL")


def _loose(x: Expr, keys: list[Expr]) -> bool:
    """Does the expression use a column outside any summary that is not a grouping column?"""
    if any(_same(x, k) for k in keys) or isinstance(x, Agg):
        return False
    if isinstance(x, Var):
        return x.table != "calculated"
    from .tree import children

    return any(_loose(c, keys) for c in children(x))


def _same(a: Expr, b: Expr) -> bool:
    if isinstance(a, Var) and isinstance(b, Var):
        return a.name == b.name and (a.table == b.table or None in (a.table, b.table))
    return a == b


@dataclass(frozen=True)
class _Reversed:
    """Turns a sort key around, for BY DESCENDING."""

    key: tuple

    def __lt__(self, other: _Reversed) -> bool:
        return other.key < self.key
