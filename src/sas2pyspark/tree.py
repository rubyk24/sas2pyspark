"""The program as data: what the parser produces, and what the engine and the compiler read."""

from __future__ import annotations

from dataclasses import dataclass, field


# ---- expressions ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Num:
    value: float | None  # None is a missing value, written as a single dot
    date: tuple[int, int, int] | None = field(default=None, compare=False)  # written as '01JAN2020'd


@dataclass(frozen=True)
class Str:
    value: str


@dataclass(frozen=True)
class Var:
    name: str
    table: str | None = None  # only in PROC SQL


@dataclass(frozen=True)
class Edge:
    """first.x or last.x"""

    which: str
    name: str


@dataclass(frozen=True)
class Item:
    """An array element, a{i}."""

    array: str
    index: Expr


@dataclass(frozen=True)
class Unary:
    op: str
    x: Expr


@dataclass(frozen=True)
class Binary:
    op: str
    a: Expr
    b: Expr


@dataclass(frozen=True)
class In:
    x: Expr
    values: tuple[Expr, ...]


@dataclass(frozen=True)
class Call:
    name: str
    args: tuple[Expr, ...]


@dataclass(frozen=True)
class Format:
    """A format or informat used as an argument, as in put(day, date9.)."""

    text: str


@dataclass(frozen=True)
class Case:
    whens: tuple[tuple[Expr, Expr], ...]
    other: Expr | None


@dataclass(frozen=True)
class Agg:
    name: str
    x: Expr | None  # None for count(*)
    distinct: bool = False


Expr = Num | Str | Var | Edge | Item | Unary | Binary | In | Call | Format | Case | Agg


# ---- DATA step -----------------------------------------------------------------------------
@dataclass
class Dataset:
    """A data set with its options, as in claims(where=(paid > 0) in=a)."""

    name: str
    keep: list[str] = field(default_factory=list)
    drop: list[str] = field(default_factory=list)
    rename: dict[str, str] = field(default_factory=dict)
    where: Expr | None = None
    flag: str | None = None  # in=


@dataclass
class Assign:
    target: Var | Item
    value: Expr
    line: int


@dataclass
class AddTo:
    """The sum statement, `total + paid;`. Keeps its value between rows and skips missing values."""

    target: str
    value: Expr
    line: int


@dataclass
class If:
    condition: Expr
    yes: list[Statement]
    no: list[Statement]
    line: int


@dataclass
class KeepOnlyIf:
    condition: Expr
    line: int


@dataclass
class Loop:
    counter: str
    start: Expr
    stop: Expr
    step: Expr | None
    body: list[Statement]
    line: int


@dataclass
class While:
    condition: Expr
    until: bool
    body: list[Statement]
    line: int


@dataclass
class Output:
    datasets: list[str]
    line: int


@dataclass
class Delete:
    line: int


Statement = Assign | AddTo | If | KeepOnlyIf | Loop | While | Output | Delete


@dataclass
class DataStep:
    outputs: list[Dataset]
    line: int
    text: str = ""
    how: str = "none"  # set, merge, file or none
    inputs: list[Dataset] = field(default_factory=list)
    by: list[tuple[str, bool]] = field(default_factory=list)  # (variable, descending)
    end: str | None = None
    where: Expr | None = None
    retain: dict[str, Expr | None] = field(default_factory=dict)
    lengths: dict[str, tuple[bool, int]] = field(default_factory=dict)  # name → (is text, length)
    formats: dict[str, str] = field(default_factory=dict)
    arrays: dict[str, list[str]] = field(default_factory=dict)
    keep: list[str] = field(default_factory=list)
    drop: list[str] = field(default_factory=list)
    rename: dict[str, str] = field(default_factory=dict)
    fields: list[tuple[str, bool, str | None]] = field(default_factory=list)  # INPUT: name, is text, informat
    file: dict[str, str] = field(default_factory=dict)  # INFILE options
    informats: dict[str, str] = field(default_factory=dict)
    body: list[Statement] = field(default_factory=list)


# ---- procedures ----------------------------------------------------------------------------
@dataclass
class Sort:
    data: Dataset
    out: Dataset
    by: list[tuple[str, bool]]
    nodupkey: bool
    line: int
    text: str = ""


@dataclass
class Means:
    data: Dataset
    line: int
    text: str = ""
    classes: list[str] = field(default_factory=list)
    by: list[tuple[str, bool]] = field(default_factory=list)
    vars: list[str] = field(default_factory=list)
    nway: bool = False
    missing: bool = False
    where: Expr | None = None
    outputs: list[tuple[Dataset, list[tuple[str, str, str]]]] = field(
        default_factory=list
    )  # statistic, variable, name


@dataclass
class Transpose:
    data: Dataset
    out: Dataset
    line: int
    text: str = ""
    by: list[tuple[str, bool]] = field(default_factory=list)
    id: str | None = None
    vars: list[str] = field(default_factory=list)
    prefix: str = ""
    name: str = "_name_"


@dataclass
class Join:
    dataset: Dataset
    alias: str
    how: str  # from, inner, left, right, full
    on: Expr | None


@dataclass
class Select:
    """One CREATE TABLE ... AS SELECT."""

    table: str
    columns: list[tuple[Expr | None, str | None]]  # (None, alias) means every column (of alias)
    joins: list[Join]
    line: int
    text: str = ""
    distinct: bool = False
    where: Expr | None = None
    group: list[Expr] = field(default_factory=list)
    having: Expr | None = None
    order: list[tuple[Expr, bool]] = field(default_factory=list)


@dataclass
class ValueFormat:
    """PROC FORMAT: ranges and the label each one gets."""

    name: str
    is_text: bool
    ranges: list[
        tuple[float | str | None, bool, float | str | None, bool, str]
    ]  # low, open?, high, open?, label
    other: str | None
    line: int
    text: str = ""


@dataclass
class Skipped:
    """A step that only prints, so there is nothing to convert."""

    what: str
    line: int
    text: str = ""


@dataclass
class Unread:
    """A step with something the parser does not know. The rest of the program can still be converted."""

    problem: Exception
    line: int
    writes: list[str] = field(default_factory=list)
    text: str = ""


Step = DataStep | Sort | Means | Transpose | Select | ValueFormat | Skipped | Unread


def walk(x: Expr):
    """The expression and everything inside it."""
    yield x
    for child in children(x):
        yield from walk(child)


def children(x: Expr) -> list[Expr]:
    match x:
        case Item(_, i):
            return [i]
        case Unary(_, a):
            return [a]
        case Binary(_, a, b):
            return [a, b]
        case In(a, values):
            return [a, *values]
        case Call(_, args):
            return list(args)
        case Case(whens, other):
            return [e for pair in whens for e in pair] + ([other] if other else [])
        case Agg(_, a, _):
            return [a] if a else []
        case _:
            return []


def mapped(x: Expr, f) -> Expr:
    """The same expression, with f applied to its direct parts."""
    match x:
        case Item(array, i):
            return Item(array, f(i))
        case Unary(op, a):
            return Unary(op, f(a))
        case Binary(op, a, b):
            return Binary(op, f(a), f(b))
        case In(a, values):
            return In(f(a), tuple(f(v) for v in values))
        case Call(name, args):
            return Call(name, tuple(a if isinstance(a, Format) else f(a) for a in args))
        case Case(whens, other):
            return Case(tuple((f(c), f(v)) for c, v in whens), f(other) if other else None)
        case Agg(name, a, distinct):
            return Agg(name, f(a) if a else None, distinct)
        case _:
            return x


def like(new: Statement, old: Statement) -> Statement:
    """Keeps the original text with a statement that was rewritten."""
    if hasattr(old, "source"):
        new.source = old.source
    return new


def statements(body: list[Statement]):
    """Every statement, including those inside IF and DO."""
    for s in body:
        yield s
        if isinstance(s, If):
            yield from statements(s.yes)
            yield from statements(s.no)
        elif isinstance(s, Loop | While):
            yield from statements(s.body)


def expressions(s: Statement) -> list[Expr]:
    """The expressions written directly in one statement."""
    match s:
        case Assign(target, value, _):
            return [value, *([target.index] if isinstance(target, Item) else [])]
        case AddTo(_, value, _):
            return [value]
        case If(c, _, _, _) | KeepOnlyIf(c, _) | While(c, _, _, _):
            return [c]
        case Loop(_, a, b, c, _, _):
            return [e for e in (a, b, c) if e is not None]
        case _:
            return []
