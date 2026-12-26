"""Turns one DATA step into one PySpark function.

First a plan: which values are carried from row to row, and which is the simplest translation
that keeps their meaning (plain columns, window functions, or a fold over the rows of a group).
Then the code, with the original statement as a comment above each line.
"""

from __future__ import annotations

import keyword
import re
import textwrap
from dataclasses import dataclass, field, replace

from .errors import Unsupported
from .flow import Flow, Running, as_window, events, name_lags, reads, tidy
from .layout import Column, Columns, Layout, after_options, kind, layout, writes
from .tree import (
    AddTo,
    Assign,
    Binary,
    Call,
    Dataset,
    DataStep,
    Delete,
    Edge,
    Expr,
    If,
    Item,
    KeepOnlyIf,
    Loop,
    Num,
    Output,
    Statement,
    Str,
    Unary,
    ValueFormat,
    Var,
    While,
    expressions,
    statements,
    walk,
)  # fmt: skip
from .writer import AND, SIGN, Code, Writer, both, filled_unless, opposite, quoted, whole

RESERVED = {"df", "r", "F", "sas", "Window"}


@dataclass
class Table:
    """What is known about a data set at one point of the program."""

    columns: Columns
    variable: str  # its name in the converted program
    order: list[str] = field(default_factory=list)  # columns that give the order of the rows
    keys: list[frozenset[str]] = field(default_factory=list)  # columns that are never the same twice
    source: str | None = None  # the input whose rows these are, as long as no step has changed them


@dataclass
class Plan:
    step: DataStep  # with the rewritten statements
    layout: Layout
    columns: Columns
    from_input: set[str]
    carried: set[str]
    running: dict[str, Running]
    start: dict[str, Expr]
    constants: dict[str, Expr]
    mode: str  # columns, windows or fold
    partition: list[str]
    edges: bool
    simple_merge: bool
    changed: set[str]

    @property
    def by(self) -> list[str]:
        return [n for n, _ in self.step.by]

    @property
    def uses_order(self) -> bool:
        """Does the result depend on the order of the rows?"""
        counted = any(
            isinstance(p, Var) and p.name in ("_n_", self.step.end)
            for s in statements(self.step.body)
            for x in expressions(s)
            for p in walk(x)
        )
        merges = self.step.how == "merge" and not self.simple_merge
        return self.edges or bool(self.carried) or counted or merges


def plan_step(step: DataStep, tables: dict[str, Table], formats: dict[str, ValueFormat]) -> Plan:
    lay = layout(step, {n: t.columns for n, t in tables.items()}, formats)
    if step.how == "merge" and not step.by:
        raise Unsupported("MERGE without BY", step.line)
    body, lags = name_lags(tidy(step.body))
    columns = dict(lay.columns)
    for name, argument in lags.items():
        columns[name] = columns[name.replace("_lag", "_prev")] = kind(argument, columns, formats)
    from_input = set().union(*lay.from_input) if lay.from_input else set()

    added = {s.target for s in statements(body) if isinstance(s, AddTo)}
    kept = (lay.retained | set(lags)) - from_input
    start: dict[str, Expr] = {}
    for name in kept:
        given = step.retain.get(name)
        empty = (
            Str(" ")
            if columns[name].is_text
            else Num(0.0 if name in added and name not in step.retain else None)
        )
        start[name] = given if given is not None else empty
    changed = _assigned(body, step.arrays)
    constants = {n: x for n, x in start.items() if n not in changed}
    kept -= set(constants)

    new = replace(step, body=body)
    written = {old for names in lay.source_names.values() for old in names.values()}
    flow = Flow(new, kept, written, writes(step))
    carried = flow.carried()
    level = flow.resets_at() if carried and step.by else None
    partition = [n for n, _ in step.by][: level + 1] if level is not None else []

    running: dict[str, Running] = {}
    waiting = set(carried)
    while found := {
        n: w for n in sorted(waiting) if (w := as_window(new, n, waiting, start[n], from_input - changed))
    }:
        running |= found
        waiting -= set(found)
    sort_columns = {n for n, _ in step.by} | {o.split()[0] for d in step.inputs for o in _order_of(d, tables)}
    if waiting or (running and changed & sort_columns):
        mode, running = "fold", {}
    else:
        mode = "windows" if running else "columns"

    edges = any(isinstance(p, Edge) for s in statements(body) for x in expressions(s) for p in walk(x))
    plan = Plan(
        new,
        lay,
        columns,
        from_input,
        carried,
        running,
        start,
        constants,
        mode,
        partition,
        edges,
        False,
        changed,
    )
    if step.how == "merge":
        plan.simple_merge = _is_join(plan, tables)
    _check_carry_over(plan, tables)
    return plan


def _order_of(d: Dataset, tables: dict[str, Table]) -> list[str]:
    return [_renamed(o, d.rename) for o in tables[d.name].order]


def _renamed(item: str, names: dict[str, str]) -> str:
    name, _, down = item.partition(" ")
    return f"{names.get(name, name)} {down}".strip()


def _assigned(body: list[Statement], arrays: dict[str, list[str]]) -> set[str]:
    out: set[str] = set()
    for s in statements(body):
        match s:
            case Assign(Var(name), _, _) | AddTo(name, _, _):
                out.add(name)
            case Assign(Item(array, _), _, _):
                out |= set(arrays[array])
            case Loop():
                out.add(s.counter)
    return out


def _unique_sides(plan: Plan, tables: dict[str, Table]) -> list[bool]:
    by = set(plan.by)
    out = []
    for d in plan.step.inputs:
        table = tables[d.name]
        keys = [frozenset(d.rename.get(n, n) for n in key) for key in table.keys]
        out.append(any(key <= by for key in keys))
    return out


def _is_join(plan: Plan, tables: dict[str, Table]) -> bool:
    """MERGE is a join if at most one side has several rows for a key and no variable is shared."""
    names = [n for part in plan.layout.from_input for n in part if n not in plan.by]
    return (
        _unique_sides(plan, tables).count(False) <= 1
        and len(names) == len(set(names))
        and not plan.edges
        and not plan.carried
        and not plan.step.end
    )


def _check_carry_over(plan: Plan, tables: dict[str, Table]) -> None:
    """A variable from the "one" side of a MERGE is read once and then stays for the whole group. If
    the program changes it, the next rows see the change. That is almost always a mistake in the
    original program, so it is reported instead of copied, unless the change is the same anyway."""
    step, sides = plan.step, plan.layout.from_input
    if len(sides) < 2:
        return
    unique = _unique_sides(plan, tables) if step.how == "merge" else [True] * len(sides)
    level = {d.flag for d in step.inputs if d.flag} | set(plan.by)
    if step.how == "merge":
        level |= {n for part, one in zip(sides, unique, strict=True) if one for n in part} - plan.changed
    written, _, _ = events(step.body)
    for name in sorted(plan.changed & plan.from_input - set(plan.by)):
        inside = [i for i, part in enumerate(sides) if name in part]
        if step.how == "merge":
            many = [i for i, one in enumerate(unique) if not one]
            if not many or (len(many) == 1 and many[0] in inside):
                continue
        elif len(inside) == len(sides):
            continue
        for e in written.get(name, []):
            value = e.statement.value
            fills = isinstance(value, Num | Str) and value not in (Num(None), Str(" "))
            parts = [p for g, holds in e.guards for p in (_all_of(g) if holds else [g])]
            tests = [g for g in parts if not (fills and _asks_missing(g, name))]
            seen = set().union(reads(value, step.arrays), *(reads(g, step.arrays) for g in tests))
            loose = any(isinstance(p, Edge) for g in tests for p in walk(g))
            if isinstance(e.statement, AddTo) or not seen <= level or loose:
                raise Unsupported(
                    f"{name} is read once per group and then changed, so SAS carries the change on to the next rows",
                    e.statement.line,
                )


def _all_of(x: Expr) -> list[Expr]:
    return [*_all_of(x.a), *_all_of(x.b)] if isinstance(x, Binary) and x.op == "and" else [x]


def _asks_missing(x: Expr, name: str) -> bool:
    return x in (
        Call("missing", (Var(name),)),
        Binary("=", Var(name), Str(" ")),
        Binary("=", Var(name), Num(None)),
    )


# ---- writing the code ----------------------------------------------------------------------
@dataclass
class Leaf:
    statement: Assign | AddTo


@dataclass
class Choice:
    condition: Expr | Code
    yes: Leaf | Choice | None  # None keeps the value
    no: Leaf | Choice | None


class StepWriter:
    def __init__(
        self,
        plan: Plan,
        tables: dict[str, Table],
        formats: dict[str, ValueFormat],
        ordered: set[str],
    ):
        self.plan, self.step, self.tables, self.formats = plan, plan.step, tables, formats
        self.ordered = ordered  # outputs whose row order matters later on
        self.lines: list[str] = []
        self.depth = 1
        self.known: set[str] = set()  # variables that have a value at this point
        self.fold = plan.mode == "fold"
        self.names = 0
        self.alive: str | None = None  # in a fold: the condition that the row was not dropped
        self.windows: dict[tuple[str, ...], str] = {}
        self.inline: dict[str, str] = {}
        self.finished = False
        self.loop_rows: list[str] = []  # counters of loops that write one row per turn
        self.found: list[tuple[str, int]] = []  # what to watch out for, with the line
        self.arrays_used: set[str] = set()
        self.line = plan.step.line
        self.order: list[str] = []
        w = self.writer = Writer(lambda v: self.type_of(v), lambda v: self.read(v.name), formats)
        w.arrays = self.step.arrays
        w.pick, w.members = self.pick, self.all_members
        w.conditions = set(plan.layout.temporary) - {"_n_", "_error_"}
        for name, array in self.step.arrays.items():
            if len({(plan.columns[m].is_text, plan.columns[m].length) for m in array}) > 1:
                raise Unsupported(f"the array {name} mixes types or lengths", self.step.line)
        self.outputs = dict(plan.layout.source_names)
        self.many = {n for n in self.outputs if self.count_outputs(n) > 1}
        self.work = {id(w.work): n for n, w in plan.running.items()}

    # ---- helpers ---------------------------------------------------------------------------
    def type_of(self, v: Var) -> Column:
        return self.plan.columns.get(v.name, Column(False))

    def add(self, text: str) -> None:
        self.lines.append("    " * self.depth + text)

    def explain(self, at: int, text: str) -> None:
        """Puts the original statement, and what to watch out for, above the code written since."""
        pad = "    " * self.depth
        notes = [f"{pad}#   ! {n}" for n in self.writer.notes]
        self.found += [(n, self.line) for n in self.writer.notes]
        self.writer.notes = []
        self.lines[at:at] = [f"{pad}# {row}".rstrip() for row in text.splitlines()] + notes

    def field(self, name: str) -> str:
        """A variable by its name."""
        if not self.fold:
            return f"F.col({quoted(name)})"
        odd = keyword.iskeyword(name) or name == "output" or not name.isidentifier()
        return f"r[{quoted(name)}]" if odd else f"r.{name}"

    def read(self, name: str) -> str:
        if name in self.inline:
            return self.inline[name]
        if name in self.writer.conditions:
            return self.field(name)
        if name.startswith(("first_", "last_")) and name.split("_", 1)[1] in self.plan.by:
            return self.field(name)
        if name in self.plan.constants:
            x = self.plan.constants[name]
            return f"F.lit({self.writer.value(x)})" if x != Num(None) else "sas.missing()"
        if name not in self.known:
            return 'F.lit("")' if self.plan.columns[name].is_text else "sas.missing()"
        return self.field(name)

    def put(self, name: str, code: str, always: bool = False) -> None:
        """Gives a variable a new value."""
        kept = name in self.plan.carried
        if self.fold and self.alive and kept and not always:
            code = f"F.when({self.alive}, {code}).otherwise({self.read(name)})"
        if self.fold:
            self.add(f"{self.field(name)} = {code}")
        else:
            self.add(f"df = df.withColumn({quoted(name)}, {self.as_column(code)})")
        self.known.add(name)

    @staticmethod
    def as_column(code: str) -> str:
        plain = code.startswith(('"', "float(", "sas.date(")) or code.lstrip("-")[:1].isdigit()
        return f"F.lit({code})" if plain else code

    def new_name(self, prefix: str) -> str:
        self.names += 1
        return f"{prefix}{self.names}"

    def count_outputs(self, name: str) -> int:
        def count(body: list[Statement]) -> int:
            n = 0
            for s in body:
                match s:
                    case Output(names, _):
                        n += not names or name in names
                    case If(_, yes, no, _):
                        n += count(yes) + count(no)
                    case Loop() | While():
                        n += 2 * count(s.body)
            return n

        return count(self.step.body) if writes(self.step) else 1

    # ---- arrays ----------------------------------------------------------------------------
    def element(self, x: Item) -> tuple[str | None, str | None]:
        """(name of the member, Python source of the name) or (None, None) if every row differs."""
        members = self.step.arrays[x.array]
        c = self.writer.number(x.index)
        if isinstance(x.index, Num):
            n = int(x.index.value or 0)
            if not 1 <= n <= len(members):
                raise Unsupported(f"element {n} of {x.array}, which has {len(members)}")
            return members[n - 1], quoted(members[n - 1])
        if not c.literal:
            return None, None
        match x.index:
            case Binary("+", a, Num(k)) if k:
                at = f"{self.writer.number(a).text} + {int(k) - 1}" if k != 1 else self.writer.number(a).text
            case _:
                at = f"{c.text} - 1"
        self.arrays_used.add(x.array)
        return None, f"{x.array}_vars[{at}]"

    def dynamic(self, source: str) -> str:
        return f"r[{source}]" if self.fold else f"F.col({source})"

    def all_members(self, array: str) -> str:
        self.arrays_used.add(array)
        return f"[{self.dynamic('v')} for v in {array}_vars]"

    def pick(self, x: Item) -> str:
        name, source = self.element(x)
        if name:
            return self.read(name)
        if source:
            return self.dynamic(source)
        return f"sas.pick({self.all_members(x.array)}, {self.writer.number(x.index).text})"

    # ---- the whole function ----------------------------------------------------------------
    def write(self) -> list[str]:
        self.read_inputs()
        body_at = len(self.lines)
        if self.fold:
            self.known |= self.plan.carried
            self.lines += ["", "    def each_row(r: sas.Row) -> None:"]
            self.depth = 2
        for name in sorted(self.many):
            if not self.fold:
                self.add(f"{_variable(name)} = []")
        self.block(self.step.body, None)
        if not writes(self.step):
            self.output(list(self.outputs), None)
        for array in sorted(self.arrays_used, reverse=True):
            members = ", ".join(quoted(m) for m in self.step.arrays[array])
            self.lines.insert(body_at, f"    {array}_vars = [{members}]")
        self.join_first_lines()
        if self.fold:
            self.depth = 1
            self.finish_fold()
        else:
            results = [
                f"sas.union(*{_variable(n)})" if n in self.many else _variable(n) for n in self.outputs
            ]
            last = self.lines[-1].strip()
            if len(results) == 1 and last.startswith(f"{results[0]} = "):
                self.lines[-1] = "    return " + last.removeprefix(f"{results[0]} = ")
            else:
                self.add("return " + ", ".join(results))
        ordered_by = ["_seq"] if self.fold else self.order
        self.result_order = {
            n: [_renamed(o, {old: new for new, old in names.items()}) for o in ordered_by]
            if n in self.ordered
            else []
            for n, names in self.outputs.items()
        }
        return self.lines

    def join_first_lines(self) -> None:
        """`df = claims` and `df = df.where(...)` right after it become `df = claims.where(...)`."""
        for i, line in enumerate(self.lines[:-1]):
            name = line.removeprefix("    df = ")
            following = self.lines[i + 1]
            if name.isidentifier() and following.startswith("    df = "):
                rest = following.removeprefix("    df = ")
                self.lines[i : i + 2] = ["    df = " + re.sub(r"\bdf\b", name, rest, count=1)]
                return

    def result_keys(self) -> dict[str, list[frozenset[str]]]:
        """Columns that identify a row of each output, as far as the program shows it."""
        plan, step = self.plan, self.step
        out: dict[str, list[frozenset[str]]] = {n: [] for n in self.outputs}
        if self.many or self.loop_rows or step.how not in ("set", "merge"):
            return out
        shared: list[frozenset[str]] = []
        if len(step.inputs) == 1:
            d = step.inputs[0]
            shared += [frozenset(d.rename.get(n, n) for n in key) for key in self.tables[d.name].keys]
        elif step.how == "merge" and all(_unique_sides(plan, self.tables)):
            shared.append(frozenset(plan.by))
        for name, names in self.outputs.items():
            keys = list(shared)
            for condition in self.conditions_of(name):
                if isinstance(condition, Edge):
                    keys.append(frozenset(plan.by[: plan.by.index(condition.name) + 1]))
            back = {old: new for new, old in names.items()}
            stays = [key for key in keys if key <= set(back) and not key & plan.changed]
            out[name] = [frozenset(back[n] for n in key) for key in stays]
        return out

    def conditions_of(self, name: str) -> list[Expr]:
        """Conditions that hold for every row of an output: `if last.x;` or `if last.x then output;`"""
        found: list[Expr] = []
        for s in self.step.body:
            match s:
                case KeepOnlyIf(condition, _):
                    found.append(condition)
                case If(condition, [Output(names, _)], _, _) if not names or name in names:
                    found.append(condition)
        parts = [[c.a, c.b] if isinstance(c, Binary) and c.op == "and" else [c] for c in found]
        return [c for part in parts for c in part]

    # ---- reading ---------------------------------------------------------------------------
    def read_inputs(self) -> None:
        step, plan = self.step, self.plan
        at = len(self.lines)
        if step.how == "none":
            self.add("df = sas.one_row()")
            self.order = ["_seq"]
            return
        if step.how == "file":
            self.read_file()
            return
        parts = [self.read_one(i, d) for i, d in enumerate(step.inputs)]
        self.known = set(plan.from_input)
        if len(parts) == 1:
            code, self.order = parts[0]
            self.add(f"df = {code}")
            if flag := step.inputs[0].flag:
                self.add(f"df = df.withColumn({quoted(flag)}, F.lit(True))")
        elif step.how == "merge":
            self.merge(parts)
        else:
            self.stack(parts)
        # The BY variables come first, then whatever decided the order before.
        by = [n + (" desc" if down else "") for n, down in step.by]
        self.order = by + [o for o in self.order if o.split()[0] not in plan.by]
        if step.where is not None:
            self.add(f"df = df.where({self.writer.condition(step.where).text})")
            self.explain(at if len(parts) > 1 else len(self.lines) - 1, _where_text(step))
        self.bundle_order()
        if plan.edges:
            keys = ", ".join(quoted(k) for k in by)
            self.add(f"df = sas.edges(df, [{keys}], order={self.order_text(self.order)})")
        if self.uses("_n_"):
            self.add(f'df = df.withColumn("_n_", sas.row_number({self.order_text(self.order)}))')
            self.known.add("_n_")
            self.global_order("_N_")
        if step.end and self.uses(step.end):
            self.add(f"df = df.withColumn({quoted(step.end)}, sas.is_last({self.order_text(self.order)}))")
            self.global_order("END=")

    def uses(self, name: str) -> bool:
        found = (p for s in statements(self.step.body) for x in expressions(s) for p in walk(x))
        return any(isinstance(p, Var) and p.name == name for p in found)

    def global_order(self, what: str) -> None:
        self.found.append(
            (f"{what} needs one order over the whole table, which one machine has to do.", self.step.line)
        )

    def order_text(self, order: list[str]) -> str:
        return "[" + ", ".join(quoted(o) for o in order) + "]"

    def read_one(self, i: int, d: Dataset) -> tuple[str, list[str]]:
        """A data set with its options applied."""
        table = self.tables[d.name]
        code, order = table.variable, list(table.order) if self.plan.uses_order or self.ordered else []
        if d.where is not None:
            before, self.known = self.known, set(table.columns)
            types, self.writer.type_of = self.writer.type_of, lambda v: table.columns[v.name]
            code += f".where({self.writer.condition(d.where).text})"
            self.known, self.writer.type_of = before, types
        seen = after_options(table.columns, d)
        hidden = [o.split()[0] for o in order if o.split()[0].startswith("_")]
        if d.keep or d.drop or d.rename:
            gone = [
                o for o in order if not o.startswith("_") and o.split()[0] not in self.kept_names(d, table)
            ]
            if gone and (self.plan.uses_order or self.ordered):
                code += f'.withColumn("_seq", sas.place({self.order_text(order)}))'
                order, hidden = ["_seq"], ["_seq"]
            order = [o for o in order if o not in gone]
            backwards = {new: old for old, new in d.rename.items()}
            picked = [
                quoted(n) if n not in backwards else f"F.col({quoted(backwards[n])}).alias({quoted(n)})"
                for n in seen
            ]
            code += f".select({', '.join([*picked, *(quoted(h) for h in hidden)])})"
        return code, [_renamed(o, d.rename) for o in order]

    @staticmethod
    def kept_names(d: Dataset, table: Table) -> set[str]:
        return {n for n in table.columns if (not d.keep or n in d.keep) and n not in d.drop}

    def merge(self, parts: list[tuple[str, list[str]]]) -> None:
        step, by = self.step, self.plan.by
        if any(down for _, down in step.by):
            raise Unsupported("MERGE with BY DESCENDING", step.line)
        flags = [d.flag or f"_in{i + 1}" for i, d in enumerate(step.inputs)]
        self.writer.conditions |= set(flags)
        sides = ", ".join(f"{quoted(f)}: {code}" for f, (code, _) in zip(flags, parts, strict=True))
        keys = ", ".join(quoted(k) for k in by)
        if self.plan.simple_merge and not self.ordered:
            self.add(f"df = sas.lookup({{{sides}}}, [{keys}])")
            self.order = []
            return
        orders = [self.order_text([o for o in order if o.split()[0] not in by]) for _, order in parts]
        orders = [o if o != "[]" else self.order_text(by[:1]) for o in orders]
        self.add(f"df = sas.merge({{{sides}}}, [{keys}], orders=[{', '.join(orders)}])")
        self.order = [*by, "_row"]
        shared = [n for n in self.plan.from_input if sum(n in p for p in self.plan.layout.from_input) > 1]
        for name in sorted(set(shared) - set(by)):
            text = f"{name} is in more than one data set of the MERGE. The one read last wins."
            self.found.append((text, step.line))

    def stack(self, parts: list[tuple[str, list[str]]]) -> None:
        step = self.step
        needs = self.plan.uses_order or bool(self.ordered)
        inner = [[o for o in order if o.split()[0] not in self.plan.by] for _, order in parts]
        same = all(o == inner[0] for o in inner) and all(x.startswith("_seq") for x in inner[0])
        codes = [
            code if same or not needs else f"sas.renumber({code}, {self.order_text(order)})"
            for code, order in parts
        ]
        self.add(f"df = sas.stack({', '.join(codes)})")
        self.order = ["_part", "_seq"] if needs else []
        for i, d in enumerate(step.inputs):
            if d.flag:
                self.add(f'df = df.withColumn({quoted(d.flag)}, F.col("_part") == {i})')

    def read_file(self) -> None:
        o, plan = self.step.file, self.plan
        patterns = {"yymmdd": "yyyyMMdd", "mmddyy": "MM/dd/yyyy", "date": "dMMMyyyy"}
        kinds = []
        for name, is_text, informat in self.step.fields:
            base = (informat or "").split(".")[0].rstrip("0123456789")
            if is_text:
                kinds.append((name, f"${plan.columns[name].length}"))
            elif base in ("", "best", "f"):
                kinds.append((name, ""))
            elif base in patterns:
                kinds.append((name, patterns[base]))
            else:
                raise Unsupported(f"the informat {informat}", self.step.line)
        sep = o.get("dlm", o.get("delimiter", "," if "dsd" in o else " "))
        skip = int(o.get("firstobs", "1"))
        if skip > 2:
            raise Unsupported("skipping more than one line of a file", self.step.line)
        columns = ", ".join(f"{quoted(n)}: {quoted(k)}" for n, k in kinds)
        tail = "" if sep == "," else f", delimiter={quoted(sep)}"
        self.add(f"df = sas.read_csv({quoted(o['path'])}, {{{columns}}}, header={skip == 2}{tail})")
        self.known, self.order = {n for n, _ in kinds}, ["_seq"]

    def bundle_order(self) -> None:
        """If the order of the result matters later, but a column it depends on is changed or left
        out, the order is packed into one hidden column first."""
        if not self.ordered:
            return
        names = {o.split()[0] for o in self.order}
        steady = {
            n for n in names if n.startswith("_seq") or (n not in self.plan.changed and self.survives(n))
        }
        if names <= steady and "_seq" in names:
            return
        if any(o.endswith(" desc") and self.plan.columns[o.split()[0]].is_text for o in self.order):
            self.add(f"df = sas.renumber(df, {self.order_text(self.order)})")
        else:
            self.add(f'df = df.withColumn("_seq", sas.place({self.order_text(self.order)}))')
        self.order = [n + (" desc" if d else "") for n, d in self.step.by] + ["_seq"]

    def survives(self, name: str) -> bool:
        return all(names.get(name) == name for n, names in self.outputs.items() if n in self.ordered)

    # ---- windows ---------------------------------------------------------------------------
    def window(self, keys: list[str]) -> str:
        """The window variable for some BY variables, declared when it is needed first."""
        key = tuple(keys)
        if key not in self.windows:
            name = "by_" + "_".join(keys) if keys else "all_rows"
            order = [o for o in self.order if o.split()[0] not in keys]
            self.add(f"{name} = sas.group([{', '.join(quoted(k) for k in keys)}], {self.order_text(order)})")
            self.windows[key] = name
            if not keys:
                self.global_order("This value")
        return self.windows[key]

    def start_of(self, x: Expr, name: str) -> str:
        code = self.writer.value(x, self.plan.columns[name], name)
        return self.as_column(code)

    def run(self, name: str, guard: Code | None) -> None:
        """Writes a running total, a last known value and so on as a window function."""
        w = self.plan.running[name]
        by = self.plan.by
        window = self.window(by[: w.upto + 1] if w.upto is not None else self.plan.partition)
        into = self.plan.columns[name]
        value = self.as_column(self.writer.value(w.value, into, name))
        only = value if guard is None else f"F.when({guard.text}, {value})"
        start = self.start_of(w.start, name)
        plain = "" if w.start == Num(0.0) else f", start={self.writer.value(w.start)}"
        match w.how:
            case "sum":
                code = f"sas.running_sum({only}, {window}{plain})"
            case "add":
                self.writer.note(f"One missing value makes {name} missing for the rest of the group.")
                when = "" if guard is None else f", when={guard.text}"
                code = f"sas.running_total({value}, {window}{plain}{when})"
            case "max" | "min":
                code = f"sas.running_{w.how}({only}, {window}, start={start})"
            case "last":
                condition = guard.text if guard else "F.lit(True)"
                code = f"sas.last_known({condition}, {value}, {window}, start={start})"
            case _:
                code = f"sas.previous({value}, {window})"
                code = f"sas.text({code})" if into.is_text else code
        self.put(name, code)

    # ---- statements ------------------------------------------------------------------------
    def block(self, body: list[Statement], guard: Code | None) -> None:
        for i, s in enumerate(body):
            if self.finished:
                return
            self.line = s.line
            try:
                self.one(s, guard, body[i + 1 :])
            except Unsupported as e:
                raise e if e.line else Unsupported(e.what, s.line) from None

    def one(self, s: Statement, guard: Code | None, rest: list[Statement]) -> None:
        if not self.fold and guard is None:
            self.values_of_the_row_before(s)
        at = len(self.lines)
        match s:
            case Assign(Var(name), Var(source), _) if source.startswith("_lag") and not self.fold:
                self.lag(name, source, rest)
                return
            case Assign(Var(name), _, _) if name.startswith("_lag") and not self.fold:
                return
            case Assign() | AddTo() if id(s) in self.work:
                name = self.work[id(s)]
                if self.plan.running[name].how == "previous":
                    if not any(name in names.values() for names in self.outputs.values()):
                        return
                    self.assign(s, guard)
                else:
                    self.run(name, guard)
            case Assign() | AddTo():
                self.assign(s, guard)
            case If():
                self.branch(s, guard)
                return
            case KeepOnlyIf(condition, _):
                self.drop(
                    both(guard, self.writer.negated(condition)), self.writer.condition(condition), guard
                )
            case Delete():
                if guard is None:
                    raise Unsupported("a DELETE that always happens", s.line)
                self.drop(guard, None, guard)
            case Output(names, _):
                self.output(names or list(self.outputs), guard)
            case Loop():
                self.loop(s, guard)
                return
            case While():
                raise Unsupported(f"DO {'UNTIL' if s.until else 'WHILE'}", s.line)
        self.explain(at, textwrap.dedent(getattr(s, "source", "")))

    def values_of_the_row_before(self, s: Statement) -> None:
        """`prev` is read here and set further down, so here it holds the value of the row before."""
        for name, w in self.plan.running.items():
            if w.how == "previous" and name not in self.known:
                touched = set().union(
                    *(reads(x, self.step.arrays) for t in statements([s]) for x in expressions(t))
                )
                if name in touched:
                    at = len(self.lines)
                    self.run(name, None)
                    self.explain(at, f"{name} still has its value from the row before")

    def lag(self, name: str, source: str, rest: list[Statement]) -> None:
        w = self.plan.running[source]
        window = self.window(self.plan.partition)
        value = self.as_column(self.writer.value(w.value))
        code = f"sas.previous({value}, {window})"
        code = f"sas.text({code})" if self.plan.columns[name].is_text else code
        user = rest[1] if len(rest) > 1 else None
        if isinstance(user, Assign) and id(user) not in self.work:
            self.inline[name] = code
        else:
            self.put(name, code)

    def assign(self, s: Assign | AddTo, guard: Code | None) -> None:
        if isinstance(s, Assign) and isinstance(s.target, Item):
            name, source = self.element(s.target)
            if name is None:
                self.assign_element(s, source, guard)
                return
            s = Assign(Var(name), s.value, s.line)
        name = s.target if isinstance(s, AddTo) else s.target.name
        self.put(name, self.tree_code(name, Leaf(s) if guard is None else Choice(guard, Leaf(s), None)))

    def assign_element(self, s: Assign, source: str | None, guard: Code | None) -> None:
        members = self.step.arrays[s.target.array]
        value = self.writer.value(s.value, self.plan.columns[members[0]], s.target.array)
        for m in members:
            if m not in self.known:
                self.put(m, self.read(m))
        self.arrays_used.add(s.target.array)
        if source is None:  # a different member for every row
            index = f"sas.whole({self.writer.column(s.target.index).text})"
            wanted, at = self.new_name("value"), self.new_name("at")
            if self.fold:
                self.add(f"{wanted}, {at} = {self.as_column(value)}, {index}")
                now = (wanted, at)
            else:
                self.add(f'df = df.withColumns({{"_{wanted}": {self.as_column(value)}, "_{at}": {index}}})')
                now = (f'F.col("_{wanted}")', f'F.col("_{at}")')
            guard = both(guard, Code(f"sas.eq({now[1]}, k)"))
            self.add(f"for k, v in enumerate({s.target.array}_vars, start=1):")
            self.depth += 1
            value, source = now[0], "v"
        else:
            self.depth += 0
        current = self.dynamic(source)
        code = value if guard is None else f"F.when({guard.text}, {value}).otherwise({current})"
        if self.fold:
            if self.alive and set(members) & self.plan.carried:
                code = f"F.when({self.alive}, {code}).otherwise({current})"
            self.add(f"r[{source}] = {code}")
        else:
            self.add(f"df = df.withColumn({source}, {self.as_column(code)})")
        if source == "v":
            self.depth -= 1

    # ---- IF --------------------------------------------------------------------------------
    def branch(self, s: If, guard: Code | None, before: str = "") -> None:
        at = len(self.lines)
        source = before + textwrap.dedent(getattr(s, "source", ""))
        resets = {n for n, w in self.plan.running.items() if w.upto is not None}
        if resets and isinstance(s.condition, Edge) and not s.no:
            left = [
                x for x in s.yes
                if not (isinstance(x, Assign) and isinstance(x.target, Var) and x.target.name in resets
                        and isinstance(x.value, Num | Str) and id(x) not in self.work)
            ]  # fmt: skip
            if not left:
                name = s.condition.name
                self.explain(at, f"{source}\n  (the window functions below start again for every {name})")
                return
            s = replace(s, yes=left)
        effects = self.effects([s])
        if effects is not None:
            self.simultaneous(effects, guard)
            self.explain(at, source)
            return
        condition = self.writer.condition(s.condition)
        if len(s.yes) == 1 and not s.no and not isinstance(s.yes[0], If):
            if isinstance(s.yes[0], KeepOnlyIf | Delete | Output | Assign | AddTo):
                self.one_guarded(s, both(guard, condition), at, source)
                return
        changed = _assigned([s], self.step.arrays)
        if isinstance(s.condition, Var | Edge) and not reads(s.condition, self.step.arrays) & changed:
            now = condition
        elif self.fold:
            name = self.new_name("if")
            self.add(f"{name} = {condition.text}")
            now = Code(name)
        else:
            name = self.new_name("if")
            self.add(f'df = df.withColumn("_{name}", {condition.text})')
            now = Code(f'F.col("_{name}")')
        self.explain(at, _head(source))
        self.block(s.yes, both(guard, now))
        if not s.no:
            return
        rest, present = both(guard, opposite(now)), set(self.writer.present)
        self.writer.present |= filled_unless(s.condition)
        if len(s.no) == 1 and isinstance(s.no[0], If):
            self.branch(s.no[0], rest, "else ")
        else:
            self.explain(len(self.lines), "else")
            self.block(s.no, rest)
        self.writer.present = present

    def one_guarded(self, s: If, guard: Code, at: int, source: str) -> None:
        inner = s.yes[0]
        if hasattr(inner, "source"):
            del inner.source  # the comment of the whole IF is enough
        self.block([inner], guard)
        self.lines[at:] = [x for x in self.lines[at:] if x.strip() != "#"]
        self.explain(at, source)

    def effects(self, body: list[Statement]) -> dict[str, Leaf | Choice] | None:
        """The new value of every variable after some statements, if they can all be worked out from
        the values before. Otherwise None, and the statements are written one after the other."""
        out: dict[str, Leaf | Choice] = {}
        for s in body:
            seen = set().union(*(reads(x, self.step.arrays) for x in expressions(s)))
            if seen & set(out) or id(s) in self.work:
                return None
            match s:
                case Assign(Var(name), value, _):
                    if name.startswith("_prev") or name.startswith("_lag"):
                        return None
                    out[name] = Leaf(s)
                case Assign(Item() as item, value, line):
                    name, _ = self.element(item)
                    if name is None:
                        return None
                    new = Assign(Var(name), value, line)
                    out[name] = Leaf(new)
                case AddTo(name, _, _):
                    if name in out:
                        return None
                    out[name] = Leaf(s)
                case If(condition, yes, no, _):
                    a, b = self.effects(yes), self.effects(no)
                    if a is None or b is None:
                        return None
                    for name in [*a, *(n for n in b if n not in a)]:
                        out[name] = Choice(condition, a.get(name, out.get(name)), b.get(name, out.get(name)))
                case _:
                    return None
        return out

    def simultaneous(self, effects: dict[str, Leaf | Choice], guard: Code | None) -> None:
        if guard is not None:
            effects = {n: Choice(guard, tree, None) for n, tree in effects.items()}
        if len(effects) == 1:
            [(name, tree)] = effects.items()
            self.put(name, self.tree_code(name, tree))
            return
        shared: dict[str, str] = {}
        codes = {n: self.tree_code(n, tree, shared) for n, tree in effects.items()}
        for text, variable in shared.items():
            self.add(f"{variable} = {text}")
        if self.fold:
            if self.alive:
                codes = {
                    n: f"F.when({self.alive}, {c}).otherwise({self.read(n)})" if n in self.plan.carried else c
                    for n, c in codes.items()
                }
            self.add(f"{', '.join(self.field(n) for n in codes)} = (")
            self.lines += [f"{'    ' * (self.depth + 1)}{c}," for c in codes.values()]
            self.add(")")
        else:
            inner = ", ".join(f"{quoted(n)}: {self.as_column(c)}" for n, c in codes.items())
            self.add(f"df = df.withColumns({{{inner}}})")
        self.known |= set(codes)

    def tree_code(self, name: str, tree: Leaf | Choice | None, shared: dict[str, str] | None = None) -> str:
        """F.when(...).when(...).otherwise(...) for one variable."""
        if tree is None:
            return self.read(name)
        if isinstance(tree, Leaf):
            s = tree.statement
            if isinstance(s, AddTo):
                return f"sas.plus({self.read(name)}, {self.writer.number(s.value).text})"
            return self.writer.value(s.value, self.plan.columns[name], name)
        chain, present = "", set(self.writer.present)
        while isinstance(tree, Choice):
            yes, no = tree.yes, tree.no
            if yes is None and not isinstance(no, Choice):
                yes, no, condition = no, yes, self.condition_of(tree.condition, True, shared)
            else:
                condition = self.condition_of(tree.condition, False, shared)
            if yes is None and no is None:
                return self.read(name)
            chain += f".when({condition}, {self.tree_code(name, yes, shared)})"
            if isinstance(tree.condition, Expr):
                self.writer.present |= filled_unless(tree.condition)
            tree = no
        if tree is None and name not in self.known and name not in self.plan.constants:
            tail = '.otherwise("")' if self.plan.columns[name].is_text else ""
        else:
            tail = f".otherwise({self.tree_code(name, tree, shared)})"
        self.writer.present = present
        return "F." + chain[1:] + tail

    def condition_of(self, x: Expr | Code, negate: bool, shared: dict[str, str] | None) -> str:
        code = x if isinstance(x, Code) else self.writer.condition(x)
        if shared is not None and len(code.text) > 34:
            code = Code(
                shared.setdefault(
                    code.text, f"line{self.line}" + ("abcdefgh"[len(shared) - 1] if shared else "")
                )
            )
        if negate:
            code = self.writer.negated(x) if isinstance(x, Expr) and len(code.text) > 12 else opposite(code)
        return code.text

    # ---- dropping rows and writing them ----------------------------------------------------
    def drop(self, gone: Code, stays: Code | None, guard: Code | None) -> None:
        keep = stays if stays is not None and guard is None else opposite(gone)
        if self.fold:
            # The rest of the statements must not run for this row, so nothing it carries may change.
            keep = keep if self.alive is None else both(Code(self.alive), keep)
            self.add(f"alive = {keep.text}")
            self.alive = "alive"
        else:
            self.add(f"df = df.where({keep.text})")

    def output(self, names: list[str], guard: Code | None) -> None:
        for name in names:
            if name not in self.outputs:
                continue
            if self.fold:
                condition = (
                    guard if self.alive is None else both(Code(self.alive), guard) if guard else Code("alive")
                )
                olds = list(dict.fromkeys(self.outputs[name].values()))
                for old in olds:
                    if old not in self.known and old not in self.writer.loops:
                        self.put(old, self.read(old), always=True)
                columns = "".join(f", {quoted(o)}" for o in olds)
                self.add(f"r.output({quoted(name)}, {condition.text if condition else None}{columns})")
                continue
            rows = "df" if guard is None else f"df.where({guard.text})"
            columns = [self.selected(new, old) for new, old in self.outputs[name].items()]
            variable = _variable(name)
            if name in self.ordered:
                extra = [o.split()[0] for o in self.order if o.startswith("_") and o != "_seq"]
                if name in self.many or self.loop_rows:
                    marks = [*(f"F.col({quoted(x)})" for x in self.loop_rows)]
                    marks += [f"F.lit(len({variable}))"] if name in self.many else []
                    packed = ", ".join(['F.col("_seq")', *marks])
                    columns.append(f'sas.packed({packed}).alias("_seq")')
                else:
                    columns += [quoted(c) for c in ["_seq", *extra] if c in ("_seq", *extra)]
            code = f"{rows}.select({', '.join(columns)})"
            self.add(f"{variable}.append({code})" if name in self.many else f"{variable} = {code}")

    def selected(self, new: str, old: str) -> str:
        if old in self.writer.loops:
            return f"F.lit(float({old})).alias({quoted(new)})"
        if old in self.known and new == old and old not in self.inline:
            return quoted(new)
        return f"{self.read(old)}.alias({quoted(new)})"

    # ---- loops -----------------------------------------------------------------------------
    def loop(self, s: Loop, guard: Code | None) -> None:
        at = len(self.lines)
        if s.counter in _assigned(s.body, self.step.arrays):
            raise Unsupported(f"changing {s.counter} inside its own loop", s.line)
        if self.expands(s, guard is not None):
            if guard is not None:
                self.add(f"df = df.where({guard.text})")
            numbers = [self.writer.number(x).text for x in (s.start, s.stop, *([s.step] if s.step else []))]
            self.add(f"df = df.withColumn({quoted(s.counter)}, F.explode(sas.counter({', '.join(numbers)})))")
            self.known.add(s.counter)
            self.loop_rows = [*self.loop_rows, s.counter]
            self.explain(at, _head(getattr(s, "source", "")) + "  → one row per turn")
            self.block(s.body, None)
            self.finished = True
            return
        bounds = [s.start, s.stop, s.step or Num(1.0)]
        fixed = all(isinstance(x, Num) and x.value is not None and x.value == int(x.value) for x in bounds)
        outer = all(self.writer.number(x).literal for x in bounds)
        if not (fixed or outer) or (fixed and bounds[2].value <= 0):
            raise Unsupported("a DO loop whose number of turns depends on the row", s.line)
        drops = any(isinstance(x, Delete | KeepOnlyIf) for x in statements(s.body))
        if self.fold and self.alive is None and drops:
            self.add("alive = F.lit(True)")
            self.alive = "alive"
        self.prepare_loop(s)
        start, stop, step = (self.writer.number(x).text for x in bounds)
        counter = s.counter if s.counter not in RESERVED else f"{s.counter}_"
        if counter != s.counter:
            raise Unsupported(f"a DO counter called {s.counter}", s.line)
        end = str(int(stop) + 1) if stop.lstrip("-").isdigit() else f"{stop} + 1"
        self.add(f"for {counter} in range({start}, {end}{'' if step == '1' else f', {step}'}):")
        self.explain(at, _head(getattr(s, "source", "")))
        was = self.writer.loops
        self.writer.loops = was | {s.counter}
        self.depth += 1
        self.block(s.body, guard)
        self.depth -= 1
        self.writer.loops = was
        if self.used_after(s):  # the counter then stands one step behind the end
            if fixed:
                turns = max(0, (int(s.stop.value) - int(s.start.value)) // int(bounds[2].value) + 1)
                self.put(s.counter, f"{whole(s.start.value + turns * bounds[2].value)}.0")
            elif step == "1":
                self.put(s.counter, f"float(max({start}, {end}))")
            else:
                raise Unsupported(f"using {s.counter} after its loop", s.line)

    def used_after(self, s: Loop) -> bool:
        """Is the counter of a loop read or written out anywhere outside the loop?"""

        def outside(body: list[Statement]):
            for x in body:
                if isinstance(x, Loop) and x.counter == s.counter:
                    continue  # this loop, or another one that sets the counter anew
                yield x
                for part in (
                    (x.yes, x.no) if isinstance(x, If) else (x.body,) if isinstance(x, Loop | While) else ()
                ):
                    yield from outside(part)

        others = list(outside(self.step.body))
        if any(s.counter in reads(x, self.step.arrays) for t in others for x in expressions(t)):
            return True
        kept = any(s.counter in names.values() for names in self.outputs.values())
        return kept and (not writes(self.step) or any(isinstance(x, Output) for x in others))

    def prepare_loop(self, s: Loop) -> None:
        """Every turn of the loop runs the same code, so its variables have to exist before it."""
        written, seen, _ = events(s.body)
        early = []
        for name in sorted(_assigned(s.body, self.step.arrays) - self.known):
            if name in self.plan.running or name.startswith(("_lag", "_prev")):
                continue
            direct = written.get(name, [])
            simple = direct and not direct[0].guards
            simple = simple and all(p > direct[0].place for p in seen.get(name, []))
            if not simple and not any(isinstance(x, Loop) and x.counter == name for x in statements(s.body)):
                early.append(name)
        for array, members in self.step.arrays.items():
            if not self.fold and len(members) > 1 and set(members) <= set(early):
                self.arrays_used.add(array)
                self.add(f"df = df.withColumns({{v: {self.read(members[0])} for v in {array}_vars}})")
                self.known |= set(members)
        for name in early:
            if name not in self.known:
                self.put(name, self.read(name), always=True)

    def expands(self, s: Loop, guarded: bool) -> bool:
        """Is the loop there to write one row per turn, with nothing carried between the turns?"""
        if self.fold or not writes(self.step):
            return False
        inside = sum(isinstance(x, Output) for x in statements(s.body))
        total = sum(isinstance(x, Output) for x in statements(self.step.body))
        stops = any(isinstance(x, Delete | KeepOnlyIf | While) for x in statements(s.body))
        if inside == 0 or inside != total or stops or self.many - self.only_in_loops(s):
            return False
        changed = _assigned(s.body, self.step.arrays) - {
            x.counter for x in statements(s.body) if isinstance(x, Loop)
        }
        if changed & set(self.plan.running):
            return False
        written = {old for names in self.outputs.values() for old in names.values()}
        turn = replace(self.step, body=s.body, by=[])
        if Flow(turn, changed, written, True).carried():
            return False
        self.many -= {n for n in self.many if self.outputs_in(s.body, n) == 1}
        self.lines = [
            x
            for x in self.lines
            if not any(x.strip() == f"{_variable(n)} = []" for n in self.outputs if n not in self.many)
        ]
        return True

    def only_in_loops(self, s: Loop) -> set[str]:
        return {n for n in self.many if self.outputs_in(s.body, n) >= 1}

    def outputs_in(self, body: list[Statement], name: str) -> int:
        return sum(isinstance(x, Output) and (not x.datasets or name in x.datasets) for x in statements(body))

    # ---- fold ------------------------------------------------------------------------------
    def finish_fold(self) -> None:
        plan = self.plan
        carried = sorted(plan.carried)
        types = lambda n: "string" if plan.columns[n].is_text else "double"  # noqa: E731
        start = ", ".join(f"{quoted(n)}: {self.start_of(plan.start[n], n)}" for n in carried)
        results = ", ".join(
            f"{quoted(name)}: {{{', '.join(f'{quoted(o)}: {quoted(types(o))}' for o in dict.fromkeys(names.values()))}}}"
            for name, names in self.outputs.items()
        )
        keys = ", ".join(quoted(k) for k in plan.partition)
        order = [o for o in self.order if o.split()[0] not in plan.partition]
        self.lines.append("")
        self.add("rows = sas.fold(")
        for part in (
            "df",
            f"keys=[{keys}]",
            f"order={self.order_text(order)}",
            f"start={{{start}}}",
            f"results={{{results}}}",
            "each_row=each_row",
        ):
            self.add(f"    {part},")
        self.add(")")
        if not plan.partition:
            self.global_order("This step")
        done = []
        for name, names in self.outputs.items():
            columns = [
                quoted(n) if n == o else f"F.col({quoted(o)}).alias({quoted(n)})" for n, o in names.items()
            ]
            if name in self.ordered:
                groups = [f'F.col("_g{i}")' for i in range(len(plan.partition))]
                packed = ", ".join([*groups, 'F.col("_line")'])
                columns.append(f'sas.packed({packed}).alias("_seq")')
            done.append(f"rows[{quoted(name)}].select({', '.join(columns)})")
        self.add("return " + ", ".join(done))


def _variable(name: str) -> str:
    """A data set name as a Python name."""
    out = name.replace(".", "_")
    return f"{out}_" if keyword.iskeyword(out) or out in RESERVED else out


def _head(source: str) -> str:
    """The beginning of a longer piece: `if paid > 0 then do;` or `if paid > 0 then`"""
    first = " ".join(source.split(";")[0].split())
    low = first.lower()
    if low.endswith(" then do") or not low.startswith(("if ", "else if ")):
        return f"{first};" if first else ""
    return first[: low.index(" then ") + 5] if " then " in low else first


def _where_text(step: DataStep) -> str:
    return "where ...;"


__all__ = ["AND", "SIGN", "Plan", "StepWriter", "Table", "Unary", "plan_step"]
