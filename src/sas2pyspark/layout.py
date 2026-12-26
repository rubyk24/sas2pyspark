"""Which variables a step has, in which order, of which type and length.

SAS fixes this before it reads a single row, and one detail causes silent damage in real
programs: a text variable gets its length from the first place it is mentioned. After
`if x then size='S'; else size='Large';` the value 'Large' is stored as 'L'.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field, replace

from .errors import Unsupported
from .tree import (
    AddTo,
    Assign,
    Binary,
    Call,
    Case,
    Dataset,
    DataStep,
    Edge,
    Expr,
    Format,
    Item,
    Loop,
    Output,
    Select,
    Str,
    ValueFormat,
    Var,
    expressions,
    statements,
    walk,
)  # fmt: skip

NUMBER, LONG_TEXT = 8, 200
_SAME_AS_FIRST = {
    "substr",
    "upcase",
    "lowcase",
    "trim",
    "strip",
    "left",
    "compress",
    "scan",
    "lag",
}
_LONG = {"catx", "cats", "tranwrd", "coalescec"}


@dataclass(frozen=True)
class Column:
    is_text: bool
    length: int = NUMBER
    format: str | None = None


Columns = dict[str, Column]


@dataclass
class Layout:
    columns: Columns  # every variable of the step
    from_input: list[set[str]]  # per input data set
    retained: set[str]
    temporary: set[str]
    outputs: dict[str, Columns] = field(default_factory=dict)
    source_names: dict[str, dict[str, str]] = field(default_factory=dict)  # output → {new name: variable}


def after_options(columns: Columns, d: Dataset) -> Columns:
    """What a data set looks like through its keep=, drop= and rename= options."""
    if d.rename and d.where is not None:
        raise Unsupported(f"rename= together with where= on {d.name}")
    for name in [*d.keep, *d.drop, *d.rename]:
        if name not in columns:
            raise Unsupported(f"{d.name} has no variable {name}")
    kept = {n: c for n, c in columns.items() if (not d.keep or n in d.keep) and n not in d.drop}
    return {d.rename.get(n, n): c for n, c in kept.items()}


def width(fmt: str, formats: dict[str, ValueFormat]) -> int:
    """How many characters a format writes."""
    own = fmt.split(".")[0].lstrip("$")
    if own in formats:
        labels = [r[4] for r in formats[own].ranges] + ([formats[own].other] if formats[own].other else [])
        return max(len(x) for x in labels)
    m = re.search(r"(\d+)$", own)
    return int(m.group(1)) if m else {"date": 7, "best": 12}.get(own, 12)


def kind(x: Expr, columns: Columns, formats: dict[str, ValueFormat]) -> Column:
    """The type and length an expression gives to a new variable."""
    text = lambda n: Column(True, max(1, n))  # noqa: E731
    match x:
        case Str(value):
            return text(len(value))
        case Var(name):
            c = columns.get(name)
            return Column(c.is_text, c.length) if c else Column(False)
        case Item(array, _):
            raise Unsupported(f"taking the type of an element of {array}")
        case Binary("||", a, b):
            return text(kind(a, columns, formats).length + kind(b, columns, formats).length)
        case Call("put", (_, Format(fmt))):
            return text(width(fmt, formats))
        case Call(name, args) if name in _SAME_AS_FIRST and args:
            return kind(args[0], columns, formats)
        case Call(name, _) if name in _LONG:
            return text(LONG_TEXT)
        case Case(whens, other):
            found = [kind(v, columns, formats) for _, v in whens] + (
                [kind(other, columns, formats)] if other else []
            )
            return (
                Column(found[0].is_text, max(c.length for c in found)) if found[0].is_text else Column(False)
            )
        case _:
            return Column(False)


def layout(step: DataStep, library: dict[str, Columns], formats: dict[str, ValueFormat]) -> Layout:
    columns: Columns = {}
    declared = {
        n: Column(is_text, size if is_text else NUMBER) for n, (is_text, size) in step.lengths.items()
    }
    columns.update(declared)

    from_input = []
    for d in step.inputs:
        if d.name not in library:
            raise Unsupported(f"the data set {d.name} is used before it exists", step.line)
        seen = after_options(library[d.name], d)
        from_input.append(set(seen))
        for name, c in seen.items():
            if name in columns and columns[name].is_text != c.is_text:
                raise Unsupported(f"{name} is text in one data set and a number in another", step.line)
            if name in columns:
                columns[name] = replace(columns[name], format=columns[name].format or c.format)
            else:
                columns[name] = c
    for name, is_text, informat in step.fields:
        if name not in columns:
            size = (
                int(re.search(r"(\d+)", informat).group(1))
                if is_text and informat and re.search(r"\d", informat)
                else 8
            )
            columns[name] = Column(is_text, size)
    if step.fields:
        from_input.append({name for name, _, _ in step.fields})

    retained, temporary = set(step.retain), {"_n_", "_error_"}
    for name, value in step.retain.items():
        if name not in columns and value is not None:
            columns[name] = kind(value, columns, formats)
    for members in step.arrays.values():
        for name in members:
            columns.setdefault(name, Column(False))
    for s in statements(step.body):
        match s:
            case Assign(Var(name), value, _) if name not in columns:
                columns[name] = kind(value, columns, formats)
            case AddTo(name, _, _):
                columns.setdefault(name, Column(False))
                retained.add(name)
            case Loop():
                columns.setdefault(s.counter, Column(False))
            case _:
                pass
    known = (
        set(columns)
        | temporary
        | {d.flag for d in step.inputs if d.flag}
        | ({step.end} if step.end else set())
    )
    for s in statements(step.body):
        for x in expressions(s):
            for part in walk(x):
                if isinstance(part, Var) and part.name not in known:
                    raise Unsupported(f"{part.name} is never given a value", s.line)
                if isinstance(part, Edge) and part.name not in [n for n, _ in step.by]:
                    raise Unsupported(f"{part.which}.{part.name} without BY {part.name}", s.line)
    for name in step.retain:
        columns.setdefault(name, Column(False))
    for name, fmt in step.formats.items():
        if name in columns:
            columns[name] = replace(columns[name], format=fmt)

    temporary |= {d.flag for d in step.inputs if d.flag} | ({step.end} if step.end else set())
    result = Layout(columns, from_input, retained, temporary)
    for out in step.outputs:
        if out.name == "_null_":
            continue
        for name in [*step.keep, *step.drop, *out.keep, *out.drop]:
            if name not in columns and name not in temporary:
                raise Unsupported(f"KEEP or DROP names {name}, which does not exist", step.line)
        names = {}
        for name in columns:
            if name in temporary or (step.keep and name not in step.keep) or name in step.drop:
                continue
            new = step.rename.get(name, name)
            if (out.keep and new not in out.keep) or new in out.drop:
                continue
            names[out.rename.get(new, new)] = name
        result.source_names[out.name] = names
        result.outputs[out.name] = {new: columns[old] for new, old in names.items()}
    return result


def check_group_names(step: Select, columns: set[str]) -> None:
    """GROUP BY name, where name is a column and also a new, calculated column: which one is meant?"""
    for g in step.group:
        if isinstance(g, Var) and g.table is None and g.name in columns:
            if any(a == g.name and not isinstance(x, Var) for x, a in step.columns if x is not None):
                raise Unsupported(
                    f"GROUP BY {g.name} is not clear: it is a column and a calculated column", step.line
                )


def writes(step: DataStep) -> bool:
    """Does the step have its own OUTPUT statement? Then SAS adds none at the end."""
    return any(isinstance(s, Output) for s in statements(step.body))
