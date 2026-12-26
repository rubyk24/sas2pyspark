"""PROC SORT, PROC MEANS, PROC FORMAT and PROC SQL as PySpark functions."""

from __future__ import annotations

from .datastep import Table
from .errors import Unsupported
from .layout import Column, Columns, after_options, check_group_names, kind
from .tree import (
    Agg,
    Binary,
    Call,
    Dataset,
    Expr,
    Format,
    Means,
    Num,
    Select,
    Sort,
    Str,
    ValueFormat,
    Var,
    children,
    mapped,
    walk,
)  # fmt: skip
from .writer import Writer, quoted

_STATISTICS = {
    "sum": "F.sum({0})",
    "mean": "F.avg({0})",
    "min": "F.min({0})",
    "max": "F.max({0})",
    "std": "F.stddev_samp({0})",
    "n": 'F.count({0}).cast("double")',
    "nmiss": 'F.count_if(F.col({0}).isNull()).cast("double")',
}


class Lines:
    """The body of one converted function, and what the reader should know about it."""

    def __init__(self):
        self.lines: list[str] = []
        self.found: list[tuple[str, int]] = []

    def add(self, text: str) -> None:
        self.lines.append("    " + text)

    def note(self, text: str, line: int) -> None:
        self.lines.append(f"    #   ! {text}")
        self.found.append((text, line))


def _writer(columns: Columns, formats: dict[str, ValueFormat]) -> Writer:
    return Writer(lambda v: _type(columns, v.name), lambda v: f"F.col({quoted(v.name)})", formats)


def _type(columns: Columns, name: str) -> Column:
    if name not in columns:
        raise Unsupported(f"there is no variable {name}")
    return columns[name]


def _picked(seen: Columns, d: Dataset, hidden: list[str]) -> str:
    back = {new: old for old, new in d.rename.items()}
    names = [quoted(n) if n not in back else f"F.col({quoted(back[n])}).alias({quoted(n)})" for n in seen]
    return f".select({', '.join([*names, *map(quoted, hidden)])})"


def _apply(
    code: str, d: Dataset, columns: Columns, formats, hidden: list[str], out: Lines
) -> tuple[str, Columns]:
    """A data set with its where=, keep=, drop= and rename= options."""
    if d.where is not None:
        w = _writer(columns, formats)
        code += f".where({w.condition(d.where).text})"
        for n in w.notes:
            out.note(n, 0)
    seen = after_options(columns, d)
    if d.keep or d.drop or d.rename:
        code += _picked(seen, d, hidden)
    return code, seen


def sort(step: Sort, table: Table, formats, ordered: bool) -> tuple[Lines | None, Table]:
    """Sorting itself needs no work: Spark tables have no order. What stays is the knowledge of the
    order, for the steps that depend on it, and NODUPKEY, which drops rows."""
    out = Lines()
    by = [n + (" desc" if down else "") for n, down in step.by]
    names = [n for n, _ in step.by]
    order = by + [o for o in table.order if o.split()[0] not in names]
    hidden = (
        [o for o in order if o.startswith("_") and o not in table.columns] if ordered or step.nodupkey else []
    )
    code, seen = _apply("{0}", step.data, table.columns, formats, hidden, out)
    keys = [k for k in table.keys if k <= set(seen)] if not step.data.rename else []
    if step.nodupkey:
        rest = [o for o in order if o.split()[0] not in names] or by[:1]
        code = f"sas.first_of_each({code}, [{', '.join(map(quoted, names))}], order=[{', '.join(map(quoted, rest))}])"
        keys = [frozenset(names)]
        out.found.append(
            (
                f"NODUPKEY keeps the first row for each {' '.join(names)}, in the order of the input.",
                step.line,
            )
        )
    code, seen = _apply(code, step.out, seen, formats, hidden, out)
    if step.out.rename:
        keys, order = [], [step.out.rename.get(o, o) for o in order]
    gone = [o for o in order if o.split()[0] not in seen and not o.startswith("_")]
    if gone and ordered:
        raise Unsupported(f"PROC SORT that drops {gone[0]}, by which it sorts", step.line)
    result = Table(seen, "", order if ordered or step.nodupkey else [], keys)
    result.source = None if step.nodupkey else table.source
    if code == "{0}":
        return None, result
    out.add(f"return {code.format(table.variable)}")
    return out, result


def means(step: Means, table: Table, formats) -> tuple[Lines, dict[str, Table]]:
    out = Lines()
    code, columns = _apply(table.variable, step.data, table.columns, formats, [], out)
    out.add(f"df = {code}")
    w = _writer(columns, formats)
    if step.where is not None:
        out.add(f"df = df.where({w.condition(step.where).text})")
    by = [n for n, _ in step.by]
    if step.classes and not step.missing:
        filled = " & ".join(
            f'(F.col({quoted(c)}) != "")' if _type(columns, c).is_text else f"F.col({quoted(c)}).isNotNull()"
            for c in step.classes
        )
        out.note(f"PROC MEANS leaves out rows where {' or '.join(step.classes)} is missing.", step.line)
        out.add(f"df = df.where({filled})")
    if by and step.classes and not step.nway:
        raise Unsupported("PROC MEANS with BY and CLASS, without NWAY", step.line)
    groups = ", ".join(quoted(n) for n in [*by, *step.classes])
    tables: dict[str, Table] = {}
    results = []
    for d, stats in step.outputs:
        parts = ['F.count(F.lit(1)).cast("double").alias("_freq_")']
        for statistic, variable, name in stats:
            if statistic not in _STATISTICS:
                raise Unsupported(f"the statistic {statistic.upper()}", step.line)
            if _type(columns, variable).is_text:
                raise Unsupported(f"PROC MEANS of the text variable {variable}", step.line)
            parts.append(_STATISTICS[statistic].format(quoted(variable)) + f".alias({quoted(name)})")
        seen: Columns = {n: columns[n] for n in [*by, *step.classes]}
        seen |= {"_type_": Column(False), "_freq_": Column(False)} | {n: Column(False) for _, _, n in stats}
        if step.classes and not step.nway:
            total = f"sas.all_levels(df, [{groups}], [{', '.join(parts)}])"
            order = ["_type_", *step.classes]
        else:
            level = f'F.lit({2 ** len(step.classes) - 1}.0).alias("_type_")'
            total = f"df.groupBy({groups}).agg({', '.join([level, *parts])})"
            order = [*by, *step.classes]
        if d.where is None:
            kept = after_options(seen, d)
            code = total + _picked(kept, d, [])
        else:
            code, kept = _apply(total + _picked(seen, Dataset(""), []), d, seen, formats, [], out)
        results.append(code)
        order = [d.rename.get(o, o) for o in order]
        keys = [frozenset(order)] if set(order) <= set(kept) else []
        tables[d.name] = Table(kept, "", order if keys else [], keys)
    out.add("return " + ", ".join(results))
    return out, tables


def value_format(step: ValueFormat) -> list[str]:
    """PROC FORMAT becomes a small function."""
    chain = []
    if step.is_text:
        for low, open_low, high, open_high, label in step.ranges:
            if low == high:
                test = f"x == {quoted((low or '').rstrip(' '))}"
            elif open_low or open_high:
                raise Unsupported("open ranges of text in PROC FORMAT", step.line)
            else:
                test = f"x.between({quoted(low or '')}, {quoted(high or chr(0x10FFFF))})"
            chain.append((test, label))
    else:
        w = Writer(lambda v: Column(False), lambda v: "x", {})
        for low, open_low, high, open_high, label in step.ranges:
            if low == high and low is not None:
                test = f"sas.eq(x, {w.number(Num(low)).text})"
            elif low is None and high is None:
                test = "x.isNull()"
            else:
                ends = [w.number(Num(v)).text if v is not None else "None" for v in (low, high)]
                flags = "".join(
                    [", open_low=True" if open_low else "", ", open_high=True" if open_high else ""]
                )
                test = f"sas.between(x, {ends[0]}, {ends[1]}{flags})"
            chain.append((test, label))
    size = max(len(x) for x in [*(r[4] for r in step.ranges), step.other or ""])
    other = (
        quoted(step.other.rstrip(" "))
        if step.other is not None
        else (f"sas.fit(x, {size})" if step.is_text else f"sas.put_best(x, {size})")
    )
    out = [
        f"def format_{step.name}(x: Column) -> Column:",
        f'    """PROC FORMAT {"$" if step.is_text else ""}{step.name}"""',
        "    return (",
    ]
    for i, (test, label) in enumerate(chain):
        out.append(f"        {'F' if i == 0 else ''}.when({test}, {quoted(label.rstrip(' '))})")
    return [*out, f"        .otherwise({other})", "    )"]


class SelectWriter:
    """One CREATE TABLE ... AS SELECT."""

    def __init__(self, step: Select, tables: dict[str, Table], formats: dict[str, ValueFormat]):
        self.step, self.tables, self.formats, self.out = step, tables, formats, Lines()
        self.scope: dict[str, Columns] = {}
        self.open: set[str] = set()  # sides of an outer join that may have no row
        w = self.writer = Writer(self.type_of, self.ref, formats)
        w.summary = self.summary
        self.window: str | None = None

    def find(self, v: Var) -> tuple[str, Column]:
        hits = [(a, c[v.name]) for a, c in self.scope.items() if v.table in (None, a) and v.name in c]
        if not hits:
            raise Unsupported(
                f"there is no column {v.table + '.' if v.table else ''}{v.name}", self.step.line
            )
        if len(hits) > 1:
            raise Unsupported(f"{v.name} is in more than one table; say which", self.step.line)
        return hits[0]

    def type_of(self, v: Var) -> Column:
        return self.find(v)[1]

    def ref(self, v: Var) -> str:
        alias, column = self.find(v)
        if len(self.step.joins) == 1:
            return f"F.col({quoted(v.name)})"
        code = f"F.col({quoted(f'{alias}.{v.name}')})"
        return f"sas.text({code})" if column.is_text and alias in self.open else code

    def summary(self, x: Agg) -> str:
        w = self.writer
        over = f".over({self.window})" if self.window else ""
        if x.x is None:
            return f'F.count(F.lit(1)){over}.cast("double")'
        text = w.is_text(x.x)
        inner = w.plain(x.x).text if text else w.column(x.x).text
        if text:  # blank text is missing and does not count
            inner = f'F.when({inner} != "", {inner})'
        if x.name == "count" and x.distinct:
            return (
                f'F.size(F.collect_set({inner}){over}).cast("double")'
                if over
                else f'F.count_distinct({inner}).cast("double")'
            )
        if x.distinct:
            raise Unsupported(f"{x.name.upper()}(DISTINCT ...)", self.step.line)
        function = {"count": "count", "sum": "sum", "mean": "avg", "min": "min", "max": "max"}[x.name]
        code = f"F.{function}({inner}){over}"
        if x.name == "count":
            return f'{code}.cast("double")'
        return f"sas.text({code})" if text else code

    def expand(self, x: Expr) -> Expr:
        """Replaces CALCULATED columns, and names that only exist in the result, by what they mean."""
        if isinstance(x, Var):
            known = any(x.name in c for c in self.scope.values())
            if x.table == "calculated" or (x.table is None and not known):
                hits = [c for c, alias in self.step.columns if alias == x.name and c is not None]
                if hits:
                    return self.expand(hits[0])
        return mapped(x, self.expand)

    def write(self, ordered: bool) -> tuple[Lines, Table]:
        step, out, w = self.step, self.out, self.writer
        many = len(step.joins) > 1
        for j in step.joins:
            table = self.tables[j.dataset.name]
            code, seen = _apply(table.variable, j.dataset, table.columns, self.formats, [], out)
            if many:
                code += f".alias({quoted(j.alias)})"
            if j.how == "from":
                out.add(f"df = {code}")
            self.scope[j.alias] = seen
            if j.how != "from":
                condition = w.condition(j.on)
                if any(isinstance(p, Binary) and p.op == "=" for p in walk(j.on)):
                    w.note("Rows without a key match each other, as they do in SAS.")
                self.flush()
                out.add(f"df = df.join({code}, {condition.text}, {quoted(j.how)})")
                if j.how in ("left", "full"):
                    self.open.add(j.alias)
                if j.how in ("right", "full"):
                    self.open |= set(self.scope) - {j.alias}
        if step.where is not None:
            code = w.condition(self.expand(step.where)).text
            self.flush()
            out.add(f"df = df.where({code})")

        check_group_names(step, {n for c in self.scope.values() for n in c})
        columns: list[tuple[Expr, str]] = []
        for x, alias in step.columns:
            if x is not None:
                columns.append((self.expand(x), alias))
            else:
                columns += [
                    (Var(n, a if many else None), n)
                    for a, c in self.scope.items()
                    if alias in (None, a)
                    for n in c
                ]
        seen: dict[str, Expr] = {}
        for x, alias in columns:
            seen.setdefault(alias, x)
        having = self.expand(step.having) if step.having is not None else None
        summed = any(
            isinstance(p, Agg) for x in [*seen.values(), *([having] if having else [])] for p in walk(x)
        )
        if summed or step.group:
            self.grouped(seen, having)
        else:
            out.add(f"df = df.select({', '.join(self.chosen(x, a) for a, x in seen.items())})")
            self.flush(len(out.lines) - 1)
        if step.distinct:
            out.add("df = df.distinct()")
        result = Table({a: self.kind(x) for a, x in seen.items()}, "")
        keys = [self.expand(self.key(g)) for g in step.group]
        if step.group and self.window is None:
            names = [next((a for a, x in seen.items() if x == k), None) for k in keys]
            result.keys = [frozenset(names)] if None not in names else []
        if step.distinct:
            result.keys = [*result.keys, frozenset(seen)]
        if ordered:
            result.order = self.ordering(seen)
            out.add('df = df.withColumn("_seq", F.monotonically_increasing_id())')
            if not step.order:
                out.note(
                    "PROC SQL promises no order without ORDER BY, but a later step depends on it.", step.line
                )
        out.add("return df")
        return out, result

    def flush(self, at: int | None = None) -> None:
        notes, self.writer.notes = self.writer.notes, []
        rows = [f"    #   ! {n}" for n in notes]
        self.out.lines[
            at if at is not None else len(self.out.lines) : at if at is not None else len(self.out.lines)
        ] = rows
        self.out.found += [(n, self.step.line) for n in notes]

    def key(self, g: Expr) -> Expr:
        return self.step.columns[int(g.value) - 1][0] if isinstance(g, Num) else g

    def chosen(self, x: Expr, alias: str) -> str:
        if isinstance(x, Var) and x.name == alias and len(self.step.joins) == 1:
            return quoted(alias)
        code = self.writer.value(x)
        code = f"F.lit({code})" if isinstance(x, Num | Str) and x.value is not None else code
        if isinstance(x, Binary):
            return f"({code}).alias({quoted(alias)})"
        return (
            f"({code}).alias({quoted(alias)})"
            if " " in code and not code.endswith(")")
            else f"{code}.alias({quoted(alias)})"
        )

    def grouped(self, seen: dict[str, Expr], having: Expr | None) -> None:
        out, w = self.out, self.writer
        keys = [self.expand(self.key(g)) for g in self.step.group]
        loose = any(_loose(x, keys) for x in seen.values())
        codes = []
        for i, k in enumerate(keys):
            if isinstance(k, Var):
                codes.append(w.ref(k))
            else:
                out.add(f'df = df.withColumn("_g{i}", {w.value(k)})')
                codes.append(f'F.col("_g{i}")')
        if loose:
            self.window = "group"
            out.note(
                "The total is put back on every row of its group, as SAS does (remerging).", self.step.line
            )
            out.add(f"group = sas.every({', '.join(codes)})")
            parts = [self.chosen(x, a) for a, x in seen.items()]
            if having is not None:
                parts.append(f'({w.condition(having).text}).alias("_keep")')
            out.add(f"df = df.select({', '.join(parts)})")
        else:
            named = {i: next((a for a, x in seen.items() if x == k), None) for i, k in enumerate(keys)}
            groups = []
            for i, c in enumerate(codes):
                alias = quoted(named[i] or f"_k{i}")
                groups.append(alias if c == f"F.col({alias})" else f"{c}.alias({alias})")
            totals = [self.chosen(self.on_keys(x, keys, codes), a) for a, x in seen.items() if x not in keys]
            if having is not None:
                totals.append(f'({w.condition(having).text}).alias("_keep")')
            start = f"df.groupBy({', '.join(groups)})" if groups else "df"
            if totals:
                out.add(f"df = {start}.agg({', '.join(totals)})")
            else:
                out.add(f"df = df.select({', '.join(groups)}).distinct()")
        self.flush(len(out.lines) - 1)
        if having is not None:
            out.add('df = df.where("_keep")')
        out.add(f"df = df.select({', '.join(quoted(a) for a in seen)})")

    def on_keys(self, x: Expr, keys: list[Expr], codes: list[str]) -> Expr:
        return x

    def ordering(self, seen: dict[str, Expr]) -> list[str]:
        order = []
        for x, down in self.step.order:
            x = self.key(x) if isinstance(x, Num) else x
            alias = x.name if isinstance(x, Var) and x.name in seen else None
            alias = alias or next((a for a, y in seen.items() if y == self.expand(x)), None)
            if alias is None:
                raise Unsupported("ORDER BY something that is not in the result", self.step.line)
            order.append(alias + (" desc" if down else ""))
        return [*order, "_seq"]

    def kind(self, x: Expr) -> Column:
        match x:
            case Var():
                c = self.type_of(x)
                return Column(c.is_text, c.length, c.format)
            case Agg(name, inner, _):
                return self.kind(inner) if name in ("min", "max") else Column(False)
            case Call("coalesce", args):
                parts = [self.kind(a) for a in args]
                return Column(parts[0].is_text, max(p.length for p in parts))
        flat = {n: c for columns in self.scope.values() for n, c in columns.items()}
        return kind(x, flat, self.formats)


def _loose(x: Expr, keys: list[Expr]) -> bool:
    """Does it use a column outside any total that is not a grouping column?"""
    if x in keys or isinstance(x, Agg | Format):
        return False
    return True if isinstance(x, Var) else any(_loose(c, keys) for c in children(x))
