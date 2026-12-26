"""Finds out whether a DATA step really needs the row before.

RETAIN does not have to mean "row by row". What matters is whether a value from the previous
row can reach a result. That is a question about flow through the statements, and it decides
between three translations: plain columns, window functions, or a fold over the rows.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .tree import (
    AddTo,
    Assign,
    Binary,
    Call,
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
    Var,
    While,
    expressions,
    like,
    mapped,
    statements,
    walk,
)  # fmt: skip


def reads(x: Expr, arrays: dict[str, list[str]]) -> set[str]:
    """Variables an expression looks at. An array element may be any member."""
    out: set[str] = set()
    for part in walk(x):
        if isinstance(part, Var):
            out.add(part.name)
        elif isinstance(part, Item):
            out |= set(arrays[part.array])
    return out


@dataclass
class Trace:
    """What the variables may depend on from the previous row."""

    env: dict[str, set[str]]
    control: set[str] = field(default_factory=set)  # what decides that we are here at all
    to_output: set[str] = field(default_factory=set)
    at_exit: dict[str, set[str]] = field(default_factory=dict)

    def leave(self) -> None:
        for name, sources in self.env.items():
            self.at_exit.setdefault(name, set()).update(
                sources | (self.control if sources != {name} else set())
            )


class Flow:
    def __init__(self, step: DataStep, kept: set[str], written: set[str], own_output: bool):
        self.step, self.kept, self.written, self.own_output = step, kept, written, own_output

    def carried(self, starts: frozenset[str] = frozenset()) -> set[str]:
        """Retained variables whose previous value can reach an output. `starts` lists BY variables
        for which first.x is taken to be true; an empty answer then means: everything is reset."""
        t = Trace({name: {name} for name in self.kept})
        self.follow(self.step.body, t, starts)
        if not self.own_output:
            for name in self.written:
                t.to_output |= t.env.get(name, set()) | t.control
        t.leave()
        reached = set(t.to_output)
        while True:
            more = set().union(*(t.at_exit.get(n, {n}) for n in reached)) if reached else set()
            if more <= reached:
                return reached
            reached |= more

    def resets_at(self) -> int | None:
        """The BY variables up to this position start a fresh story; None if nothing ever resets."""
        names = [n for n, _ in self.step.by]
        for i in range(len(names) - 1, -1, -1):
            if not self.depends(frozenset(names[i:])):
                return i
        return None

    def depends(self, starts: frozenset[str]) -> bool:
        t = Trace({name: {name} for name in self.kept})
        self.follow(self.step.body, t, starts)
        if not self.own_output:
            for name in self.written:
                t.to_output |= t.env.get(name, set()) | t.control
        t.leave()
        wanted = self.carried()
        return bool(t.to_output) or any(t.at_exit.get(n) for n in wanted)

    def sources(self, x: Expr, t: Trace) -> set[str]:
        out: set[str] = set()
        for name in reads(x, self.step.arrays):
            out |= t.env.get(name, set())
        return out

    def decided(self, x: Expr, starts: frozenset[str]) -> bool | None:
        match x:
            case Edge("first", name) if name in starts:
                return True
            case Unary("not", a):
                inner = self.decided(a, starts)
                return None if inner is None else not inner
            case Binary("or", a, b):
                sides = {self.decided(a, starts), self.decided(b, starts)}
                return True if True in sides else False if sides == {False} else None
            case Binary("and", a, b):
                sides = {self.decided(a, starts), self.decided(b, starts)}
                return False if False in sides else True if sides == {True} else None
        return None

    def follow(self, body: list[Statement], t: Trace, starts: frozenset[str]) -> None:
        for s in body:
            match s:
                case Assign(target, value, _):
                    new = self.sources(value, t) | t.control
                    if isinstance(target, Item):
                        new |= self.sources(target.index, t)
                        for name in self.step.arrays[target.array]:
                            t.env[name] = t.env.get(name, set()) | new
                    else:
                        t.env[target.name] = new
                case AddTo(name, value, _):
                    t.env[name] = t.env.get(name, set()) | self.sources(value, t) | t.control
                case If(condition, yes, no, _):
                    known = self.decided(condition, starts)
                    if known is not None:
                        self.follow(yes if known else no, t, starts)
                        continue
                    outer = t.control
                    t.control = outer | self.sources(condition, t)
                    before = {k: set(v) for k, v in t.env.items()}
                    self.follow(yes, t, starts)
                    after_yes, t.env = t.env, before
                    self.follow(no, t, starts)
                    for name in set(after_yes) | set(t.env):
                        t.env[name] = after_yes.get(name, set()) | t.env.get(name, set())
                    leaves = any(isinstance(x, Delete | KeepOnlyIf) for x in statements([s]))
                    t.control = t.control if leaves else outer
                case KeepOnlyIf(condition, _):
                    t.leave()
                    t.control = t.control | self.sources(condition, t)
                case Delete():
                    t.leave()
                case Output():
                    for name in self.written:
                        t.to_output |= t.env.get(name, set())
                    t.to_output |= t.control
                case Loop() | While():
                    if isinstance(s, Loop):
                        t.env[s.counter] = (
                            set().union(*(self.sources(e, t) for e in expressions(s))) | t.control
                        )
                    for _ in range(2):  # twice, so that one turn can influence the next
                        before = {k: set(v) for k, v in t.env.items()}
                        self.follow(s.body, t, starts)
                        for name, old in before.items():
                            t.env[name] = t.env.get(name, set()) | old


@dataclass
class Event:
    """One place where a variable is written, with the conditions that lead there."""

    statement: Assign | AddTo
    guards: list[tuple[Expr, bool]]
    place: int


def events(body: list[Statement]) -> tuple[dict[str, list[Event]], dict[str, list[int]], list[int]]:
    """For every variable: where it is written, where it is read, and where rows are dropped."""
    writes: dict[str, list[Event]] = {}
    seen: dict[str, list[int]] = {}
    drops: list[int] = []
    place = 0

    def note_reads(s: Statement) -> None:
        for x in expressions(s):
            for part in walk(x):
                if isinstance(part, Var):
                    seen.setdefault(part.name, []).append(place)

    def visit(statements_: list[Statement], guards: list[tuple[Expr, bool]]) -> None:
        nonlocal place
        for s in statements_:
            place += 1
            note_reads(s)
            if isinstance(s, Assign) and isinstance(s.target, Var):
                writes.setdefault(s.target.name, []).append(Event(s, guards, place))
            elif isinstance(s, AddTo):
                writes.setdefault(s.target, []).append(Event(s, guards, place))
            elif isinstance(s, If):
                visit(s.yes, [*guards, (s.condition, True)])
                visit(s.no, [*guards, (s.condition, False)])
            elif isinstance(s, KeepOnlyIf | Delete):
                drops.append(place)
            elif isinstance(s, Loop | While):
                visit(s.body, [*guards, (Num(None), True)])

    visit(body, [])
    return writes, seen, drops


@dataclass
class Running:
    """A carried variable that is really a window function."""

    how: str  # sum, add, max, min, last, lag or previous
    value: Expr
    guards: list[tuple[Expr, bool]]
    start: Expr  # the value at the start of a group
    upto: int | None  # position of the BY variable that resets it, None if nothing does
    work: Statement  # the statement that the window function replaces


def constant(x: Expr) -> bool:
    return isinstance(x, Num | Str)


def as_window(
    step: DataStep, name: str, open_: set[str], start: Expr, from_input: set[str]
) -> Running | None:
    """Recognises the usual ways to carry a value: a running total, the last known value, the value
    of the row before. `open_` are the carried variables that have no window function yet."""
    writes, seen, drops = events(step.body)
    order = [n for n, _ in step.by]
    if name.startswith("_lag"):
        work = writes[name][0]
        simple = not work.guards and not reads(work.statement.value, step.arrays) & open_
        return Running("lag", work.statement.value, [], start, None, work.statement) if simple else None

    resets, others = [], []
    for e in writes.get(name, []):
        first = len(e.guards) == 1 and e.guards[0][1] and isinstance(e.guards[0][0], Edge)
        first = first and e.guards[0][0].which == "first"
        plain = isinstance(e.statement, Assign) and constant(e.statement.value)
        (resets if first and plain else others).append(e)
    if len(others) != 1 or len(resets) > 1:
        return None
    work, looked_at = others[0], seen.get(name, [])
    if resets and (resets[0].place > work.place or any(d < resets[0].place for d in drops)):
        return None
    if any(guard == Num(None) for guard, _ in work.guards):  # inside a loop
        return None
    if resets:
        start = resets[0].statement.value
    upto = order.index(resets[0].guards[0][0].name) if resets else None

    how, value = "last", work.statement.value
    if isinstance(work.statement, AddTo):
        how = "sum"
    else:
        me = Var(name)
        match value:
            case Binary("+", a, b) if me in (a, b):
                how, value = "add", b if a == me else a
            case Call("sum" | "max" | "min" as f, (a, b)) if me in (a, b):
                how, value = f, b if a == me else a
    used = reads(value, step.arrays).union(*(reads(g, step.arrays) for g, _ in work.guards))
    if used & open_:
        return None
    if how in ("add", "sum") and start == Num(None) and not isinstance(work.statement, AddTo):
        return None
    if how == "last" and not work.guards:
        # `prev = day;` at the end of a step: every read before it sees the value of the row before.
        early = [p for p in looked_at if p <= work.place]
        changed = {n for n, es in writes.items() if es} & used
        moved = any(min([*early, work.place]) < d < work.place for d in drops)
        late = [p for p in looked_at if p > work.place]
        if (
            not early
            or late
            or changed
            or not used <= from_input
            or moved
            or start not in (Num(None), Str(" "))
        ):
            return None
        return Running("previous", value, [], start, upto, work.statement)
    if any(p < work.place for p in looked_at):
        return None
    return Running(how, value, work.guards, start, upto, work.statement)


def name_lags(body: list[Statement]) -> tuple[list[Statement], dict[str, Expr]]:
    """LAG gives back what it was handed the last time it ran. Written out, that is an ordinary
    variable that is carried along: `x = lag(y)` is  _prev1 = _lag1;  _lag1 = y;  x = _prev1;"""
    lags: dict[str, Expr] = {}

    def rewrite(body: list[Statement]) -> list[Statement]:
        out: list[Statement] = []
        for s in body:
            before: list[Statement] = []

            def swap(x: Expr, before=before, line=s.line) -> Expr:
                if not (isinstance(x, Call) and x.name == "lag"):
                    return mapped(x, swap)
                argument = swap(x.args[0])
                n = len(lags) + 1
                lags[f"_lag{n}"] = argument
                before.append(Assign(Var(f"_prev{n}"), Var(f"_lag{n}"), line))
                before.append(Assign(Var(f"_lag{n}"), argument, line))
                return Var(f"_prev{n}")

            match s:
                case Assign(target, value, line):
                    target = Item(target.array, swap(target.index)) if isinstance(target, Item) else target
                    new = Assign(target, swap(value), line)
                case AddTo(name, value, line):
                    new = AddTo(name, swap(value), line)
                case If(condition, yes, no, line):
                    new = If(swap(condition), rewrite(yes), rewrite(no), line)
                case KeepOnlyIf(condition, line):
                    new = KeepOnlyIf(swap(condition), line)
                case Loop():
                    new = Loop(s.counter, s.start, s.stop, s.step, rewrite(s.body), s.line)
                case While():
                    new = While(s.condition, s.until, rewrite(s.body), s.line)
                case _:
                    new = s
            out += [*before, like(new, s)]
        return out

    return rewrite(body), lags


def tidy(body: list[Statement]) -> list[Statement]:
    """Rewrites `if first.x then total = paid; else total = total + paid;` as a reset to zero
    followed by an addition, which is what it means and what a window function can do."""
    out: list[Statement] = []
    for s in body:
        match s:
            case If(Edge("first", _), yes, no, line) if no and len(yes) == len(no):
                added = [_grows(a, b) for a, b in zip(yes, no, strict=True)]
                if all(added):
                    zero = [Assign(a.target, Num(0.0), a.line) for a in yes]
                    out += [like(If(s.condition, zero, [], line), s), *[like(n, s) for n in no]]
                    continue
        out.append(s)
    return out


def _grows(first: Statement, later: Statement) -> bool:
    if not (isinstance(first, Assign) and isinstance(first.target, Var)):
        return False
    me = first.target
    match later:
        case Assign(target, Binary("+", a, b), _) if target == me:
            return (a, b) in ((me, first.value), (first.value, me))
        case AddTo(name, value, _) if name == me.name:
            return value == first.value and isinstance(value, Num) and value.value is not None
    return False
