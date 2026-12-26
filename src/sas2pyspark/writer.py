"""Writes one SAS expression as PySpark source text.

Every expression is asked for in the way it is needed: as a condition, as a number or as text.
Text comes in two versions, because a SAS variable carries blanks up to its full length. They
only show in a few places, such as the left side of ||, and only there they are written.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from .errors import Unsupported
from .functions import DELIMITERS, split_format
from .layout import Column, width
from .tree import Agg, Binary, Call, Case, Edge, Expr, Format, In, Item, Num, Str, Unary, ValueFormat, Var

# How tightly Python binds, from loose to tight. Below ANY an operand needs brackets.
COMPARE, OR, AND, PLUS, TIMES, SIGN, ANY = 1, 2, 4, 6, 7, 8, 10
COMPARISONS = {"=": "eq", "^=": "ne", "<": "lt", "<=": "le", ">": "gt", ">=": "ge"}
OPPOSITE = {"=": "^=", "^=": "=", "<": ">=", ">=": "<", ">": "<=", "<=": ">"}

_TEXT_FUNCTIONS = {
    "upcase", "lowcase", "trim", "strip", "left", "substr", "scan", "compress", "tranwrd", "cats", "catx",
    "coalescec",
}  # fmt: skip
_NUMBER_FUNCTIONS = {
    "abs": "F.abs", "int": "sas.whole", "floor": "sas.floor", "ceil": "sas.ceil", "exp": "sas.exp",
    "log": "sas.log", "sqrt": "sas.sqrt", "coalesce": "F.coalesce", "year": "sas.year", "month": "sas.month",
    "day": "sas.day", "qtr": "sas.quarter", "weekday": "sas.weekday",
}  # fmt: skip
_TAKES_LITERALS = {
    "mod": "sas.modulo", "sum": "sas.add", "mean": "sas.mean", "min": "sas.least", "max": "sas.greatest",
    "n": "sas.count", "nmiss": "sas.count_missing", "mdy": "sas.mdy",
}  # fmt: skip
_DATE_TEXT = {
    "yymmdd": ("yyyy-M-d", "yyyyMMdd"),
    "mmddyy": ("M/d/yyyy", "MMddyyyy"),
    "ddmmyy": ("d/M/yyyy", "ddMMyyyy"),
    "date": ("dMMMyyyy",),
}


@dataclass(frozen=True)
class Code:
    text: str
    level: int = ANY
    literal: bool = False  # a plain Python value, not a Spark column

    def inside(self, level: int) -> str:
        return self.text if self.level >= level else f"({self.text})"


@dataclass(frozen=True)
class Words:
    code: Code
    longest: int
    blanks: bool  # may end in blanks

    @property
    def column(self) -> str:
        return f"F.lit({self.code.text})" if self.code.literal else self.code.text


def quoted(text: str) -> str:
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'


def whole(v: float) -> str:
    return str(int(v)) if v == int(v) and abs(v) < 1e15 else repr(v)


def both(a: Code | None, b: Code) -> Code:
    return b if a is None else Code(f"{a.inside(AND)} & {b.inside(AND)}", AND)


def opposite(a: Code) -> Code:
    if a.text.startswith("~") and a.level == SIGN:
        return Code(a.text[1:], ANY)
    return Code("~" + a.inside(SIGN), SIGN)


class Writer:
    def __init__(
        self, type_of: Callable[[Var], Column], ref: Callable[[Var], str], formats: dict[str, ValueFormat]
    ):
        self.type_of, self.ref, self.formats = type_of, ref, formats
        self.conditions: set[str] = set()  # variables that are true/false in Spark, such as in= flags
        self.loops: set[str] = set()  # DO counters that are ordinary Python numbers
        self.arrays: dict[str, list[str]] = {}
        self.pick: Callable[[Item], str] | None = None  # writes an array element
        self.members: Callable[[str], str] | None = None  # writes all elements of an array
        self.summary: Callable[[Agg], str] | None = None  # writes sum(x) and friends in PROC SQL
        self.notes: list[str] = []
        self.present: set[str] = set()  # variables that a condition around has shown to be filled

    def note(self, text: str) -> None:
        if text not in self.notes:
            self.notes.append(text)

    # ---- types -----------------------------------------------------------------------------
    def is_text(self, x: Expr) -> bool:
        match x:
            case Str() | Binary("||", _, _) | Call("put", _):
                return True
            case Var(name):
                return name not in self.loops | self.conditions and self.type_of(x).is_text
            case Item(array, _):
                return self.type_of(Var(self.arrays[array][0])).is_text
            case Call("input", (_, Format(informat))):
                return informat.startswith("$")
            case Call("coalesce" | "coalescec", args):
                return self.is_text(args[0])
            case Call(name, _):
                return name in _TEXT_FUNCTIONS
            case Case(whens, _):
                return self.is_text(whens[0][1])
            case Agg("min" | "max", a, _):
                return self.is_text(a)
        return False

    # ---- conditions ------------------------------------------------------------------------
    def condition(self, x: Expr) -> Code:
        match x:
            case Binary("and", a, b):
                before = set(self.present)
                self.present |= _filled(a) | _filled(b)
                parts = [self.condition(a), self.condition(b)]
                self.present = before
                return Code(" & ".join(p.inside(AND) for p in parts), AND)
            case Binary("or", a, b):
                return Code(" | ".join(self.condition(p).inside(OR) for p in (a, b)), OR)
            case Unary("not", a):
                return self.negated(a)
            case Binary(op, a, b) if op in COMPARISONS:
                return self.compare(op, a, b)
            case In(a, values):
                return self.one_of(a, values)
            case Edge(which, name):
                return Code(self.ref(Var(f"{which}_{name}")))
            case Var(name) if name in self.conditions:
                return Code(self.ref(x))
            case Call("missing", (a,)):
                if self.is_text(a):
                    return Code(f'{self.plain(a).inside(COMPARE + 1)} == ""', COMPARE)
                return Code(f"{self.column(a).inside(ANY)}.isNull()")
        if self.is_text(x):
            raise Unsupported("using text as a condition")
        return Code(f"sas.true({self.number(x).text})")

    def negated(self, x: Expr) -> Code:
        match x:
            case Unary("not", a):
                return self.condition(a)
            case Binary(op, a, b) if op in COMPARISONS:
                return self.compare(OPPOSITE[op], a, b)
            case Call("missing", (a,)):
                if self.is_text(a):
                    return Code(f'{self.plain(a).inside(COMPARE + 1)} != ""', COMPARE)
                return Code(f"{self.column(a).inside(ANY)}.isNotNull()")
        return opposite(self.condition(x))

    def compare(self, op: str, a: Expr, b: Expr) -> Code:
        if self.is_text(a) != self.is_text(b):
            raise Unsupported("comparing text with a number")
        if self.is_text(a):
            left, right = self.plain(a), self.plain(b)
            if left.literal:
                left = Code(f"F.lit({left.text})")
            sign = {"=": "==", "^=": "!="}.get(op, op)
            return Code(f"{left.inside(COMPARE + 1)} {sign} {right.inside(COMPARE + 1)}", COMPARE)
        if b == Num(None) and op in ("=", "<=", "^=", ">"):
            ending = "isNull()" if op in ("=", "<=") else "isNotNull()"
            return Code(f"{self.column(a).inside(ANY)}.{ending}")
        self.warn_missing(op, a, b)
        left, right = self.number(a), self.number(b)
        return Code(f"sas.{COMPARISONS[op]}({left.text}, {right.text})")

    def warn_missing(self, op: str, a: Expr, b: Expr) -> None:
        low, high = (a, b) if op in ("<", "<=") else (b, a) if op in (">", ">=") else (None, None)
        if isinstance(low, Var) and isinstance(high, Num) and low.name not in self.present | self.loops:
            self.note(f"A missing {low.name} counts as smaller, so it is included here.")

    def one_of(self, a: Expr, values: tuple[Expr, ...]) -> Code:
        if any(not isinstance(v, Num | Str) for v in values):
            raise Unsupported("IN with something other than fixed values")
        if self.is_text(a):
            items = ", ".join(quoted(v.value.rstrip(" ")) for v in values)
            return Code(f"{self.plain(a).inside(ANY)}.isin({items})")
        numbers = [v for v in values if v.value is not None]
        column = self.column(a)
        found = Code(f"sas.one_of({', '.join([column.text, *(self.number(v).text for v in numbers)])})")
        if len(numbers) == len(values):
            return found
        return Code(f"{column.inside(ANY)}.isNull() | {found.text}", OR)

    # ---- numbers ---------------------------------------------------------------------------
    def column(self, x: Expr) -> Code:
        """A number as a Spark column, also when it is a fixed value."""
        c = self.number(x)
        return Code(f"F.lit({self.floating(c)})") if c.literal else c

    @staticmethod
    def floating(c: Code) -> str:
        """A Python number that Spark stores as a double and not as an integer."""
        if c.text.lstrip("-").isdigit():
            return c.text + ".0"
        return c.text if any(ch in c.text for ch in ".e") and "(" not in c.text else f"float({c.text})"

    def number(self, x: Expr) -> Code:
        match x:
            case Num(None):
                return Code("sas.missing()")
            case Num(value, date):
                if date:
                    return Code("sas.date({}, {}, {})".format(*date), literal=True)
                return Code(whole(value), SIGN if value < 0 else ANY, True)
            case Var(name) if name in self.loops:
                return Code(name, literal=True)
            case Var(name) if name not in self.conditions:
                if self.is_text(x):
                    raise Unsupported(f"using the text variable {name} as a number")
                return Code(self.ref(x))
            case Item():
                return Code(self.pick(x))
            case Unary("-", a):
                inner = self.number(a)
                return Code("-" + inner.inside(SIGN), SIGN, inner.literal)
            case Binary("+" | "-" | "*" | "/" | "**" as op, a, b):
                return self.arithmetic(op, a, b)
            case Case():
                return Code(self.cases(x, lambda v: self.value(v)))
            case Agg():
                return Code(self.summary(x))
            case Call(name, args) if name != "missing":
                return self.call(name, args)
        return Code(f"sas.num({self.condition(x).text})")

    def arithmetic(self, op: str, a: Expr, b: Expr) -> Code:
        left, right = self.number(a), self.number(b)
        literal = left.literal and right.literal
        if literal and isinstance(a, Num) and isinstance(b, Num) and not (op == "/" and b.value == 0):
            x, y = a.value, b.value
            result = {"+": x + y, "-": x - y, "*": x * y, "/": x / y if y else None}.get(op)
            if result is not None:
                return self.number(Num(result))
        if op == "**":
            return Code(f"sas.power({left.text}, {right.text})")
        if op == "/" and not (isinstance(b, Num) and b.value):
            return Code(f"sas.divide({left.text}, {right.text})")
        level = PLUS if op in "+-" else TIMES
        return Code(f"{left.inside(level)} {op} {right.inside(level + (op in '-/'))}", level, literal)

    def cases(self, x: Case, value: Callable[[Expr], str]) -> str:
        parts = [f"when({self.condition(c).text}, {value(v)})" for c, v in x.whens]
        other = f".otherwise({value(x.other)})" if x.other else '.otherwise("")' if self.is_text(x) else ""
        return "F." + ".".join(parts) + other

    def call(self, name: str, args: tuple[Expr, ...]) -> Code:
        if name in ("today", "date", "datetime", "time", "ranuni", "rand"):
            raise Unsupported(f"{name.upper()}() gives another answer every time")
        if name in _NUMBER_FUNCTIONS:
            return Code(f"{_NUMBER_FUNCTIONS[name]}({', '.join(self.column(a).text for a in args)})")
        if name in _TAKES_LITERALS:
            if any(self.is_text(a) for a in args):
                raise Unsupported(f"{name.upper()}() with text")
            for array, names in self.arrays.items():
                if len(args) > 1 and [Var(n) for n in names] == list(args):
                    return Code(f"{_TAKES_LITERALS[name]}(*{self.members(array)})")
            return Code(f"{_TAKES_LITERALS[name]}({', '.join(self.number(a).text for a in args)})")
        match name, args:
            case "round", (a, *unit):
                if unit and not isinstance(unit[0], Num):
                    raise Unsupported("ROUND to a unit that is not a fixed number")
                size = f", {self.number(unit[0]).text}" if unit else ""
                return Code(f"sas.round_to({self.column(a).text}{size})")
            case "length", (a,):
                return Code(f"sas.length({self.words(a).column})")
            case "index", (a, part):
                exact = not isinstance(part, Str) or part.value.endswith(" ")
                return Code(f"sas.index({self.words(a, exact).column}, {self.words(part, True).code.text})")
            case "intck", (Str(interval), a, b):
                return Code(f"sas.intck({_interval(interval)}, {self.column(a).text}, {self.column(b).text})")
            case "intnx", (Str(interval), a, n, *where):
                if where and not isinstance(where[0], Str):
                    raise Unsupported("INTNX with an alignment that is not a fixed value")
                side = where[0].value.strip().lower()[:1] if where else "b"
                if side not in ("b", "e", "s") or (side == "s" and "week" in interval.lower()):
                    raise Unsupported(f"INTNX with the alignment {where[0].value!r}")
                tail = "" if side == "b" else f", {quoted(side)}"
                day = self.column(a).text
                return Code(f"sas.intnx({_interval(interval)}, {day}, {self.number(n).text}{tail})")
            case "input", (a, Format(informat)):
                return self.read(a, informat)
        raise Unsupported(f"the function {name.upper()}")

    def read(self, a: Expr, informat: str) -> Code:
        base, size, decimals = split_format(informat)
        words = self.words(a)
        text = (
            words.column
            if size is None or size >= words.longest
            else f"F.substring({words.column}, 1, {size})"
        )
        if base in _DATE_TEXT:
            return Code(f"sas.read_date({text}, {', '.join(map(quoted, _DATE_TEXT[base]))})")
        if base in ("", "f", "best", "comma") and not decimals:
            return Code(f"sas.read_number({text}{', commas=True' if base == 'comma' else ''})")
        raise Unsupported(f"the informat {informat}")

    # ---- text ------------------------------------------------------------------------------
    def plain(self, x: Expr) -> Code:
        """Text without the blanks at its end."""
        w = self.words(x)
        return Code(f"F.rtrim({w.code.text})") if w.blanks else w.code

    def words(self, x: Expr, exact: bool = False) -> Words:
        """Text. With `exact`, including every blank that SAS would have at the end."""
        match x:
            case Str(value):
                value = value if exact else value.rstrip(" ")
                return Words(Code(quoted(value), literal=True), len(x.value), value.endswith(" "))
            case Var(name):
                if not self.is_text(x):
                    raise Unsupported(f"using the number {name} as text")
                return self.stored_text(self.ref(x), self.type_of(x).length, exact)
            case Item(array, _):
                return self.stored_text(self.pick(x), self.type_of(Var(self.arrays[array][0])).length, exact)
            case Binary("||", _, _):
                parts = _joined(x)
                if any(not self.is_text(p) for p in parts):
                    raise Unsupported("joining a number with ||")
                written = [self.words(p, True) for p in parts[:-1]] + [self.words(parts[-1], exact)]
                last = parts[-1]
                blanks = not (isinstance(last, Str) and last.value.strip(" ")) or written[-1].blanks
                code = Code(f"F.concat({', '.join(w.column for w in written)})")
                return Words(code, sum(w.longest for w in written), blanks)
            case Case():
                parts = [self.words(v) for v in [v for _, v in x.whens] + ([x.other] if x.other else [])]
                longest = max(p.longest for p in parts)
                code = self.cases(x, lambda v: self.plain(v).text)
                return Words(Code(f"sas.pad({code}, {longest})") if exact else Code(code), longest, exact)
            case Agg(_, a, _):
                return Words(Code(self.summary(x)), self.words(a).longest, False)
            case Call(name, args):
                return self.text_call(name, args, exact)
        raise Unsupported("a number where text is needed")

    @staticmethod
    def stored_text(ref: str, length: int, exact: bool) -> Words:
        return Words(Code(f"sas.pad({ref}, {length})" if exact else ref), length, exact)

    def text_call(self, name: str, args: tuple[Expr, ...], exact: bool) -> Words:
        def fixed(i: int, what: str) -> str:
            if not isinstance(args[i], Str):
                raise Unsupported(f"{name.upper()} with a {what} that is not a fixed value")
            return args[i].value

        match name, args:
            case (("upcase" | "lowcase"), (a,)):
                w = self.words(a, exact)
                return Words(
                    Code(f"F.{'upper' if name == 'upcase' else 'lower'}({w.column})"), w.longest, w.blanks
                )
            case "strip", (a,):
                w = self.words(a)
                return Words(Code(f"F.trim({w.column})"), w.longest, False)
            case "trim", (a,):
                w = self.words(a)
                return Words(Code(f"sas.trim({w.column})"), w.longest, True) if exact else w
            case "left", (a,):
                w = self.words(a)
                moved = f"F.ltrim({w.column})"
                return Words(
                    Code(f"sas.pad({moved}, {w.longest})") if exact else Code(moved),
                    w.longest,
                    exact or w.blanks,
                )
            case "substr", (a, start, *size):
                w = self.words(a, exact)
                known = all(isinstance(n, Num) and n.value and n.value >= 1 for n in (start, *size))
                if known and size:
                    at, n = int(start.value), int(size[0].value)
                    return Words(Code(f"F.substring({w.column}, {at}, {n})"), min(n, w.longest), True)
                rest = "".join(f", {self.number(n).text}" for n in (start, *size))
                longest = (
                    int(size[0].value) if size and isinstance(size[0], Num) and size[0].value else w.longest
                )
                return Words(Code(f"sas.substr({w.column}{rest})"), max(1, min(longest, w.longest)), True)
            case "scan", (a, n, *marks):
                chars = fixed(2, "list of delimiters") if marks else DELIMITERS
                w = self.words(a, exact and " " not in chars)
                tail = f", {quoted(chars)}" if marks else ""
                return Words(
                    Code(f"sas.scan({w.column}, {self.number(n).text}{tail})"), w.longest, " " not in chars
                )
            case "compress", (a, *marks):
                if len(marks) > 1:
                    raise Unsupported("COMPRESS with modifiers")
                chars = fixed(1, "list of characters") if marks else " "
                w = self.words(a, exact and " " not in chars)
                tail = f", {quoted(chars)}" if chars != " " else ""
                return Words(Code(f"sas.compress({w.column}{tail})"), w.longest, " " not in chars)
            case "tranwrd", (a, _, _):
                old, new = fixed(1, "text to find"), fixed(2, "replacement")
                w = self.words(a, exact or old.endswith(" "))
                return Words(Code(f"sas.replace({w.column}, {quoted(old)}, {quoted(new)})"), 200, True)
            case (("cats" | "catx"), _):
                between = fixed(0, "delimiter") if name == "catx" else ""
                items = args[1:] if name == "catx" else args
                written = [
                    self.words(a).column if self.is_text(a) else f"sas.shown({self.column(a).text})"
                    for a in items
                ]
                return Words(Code(f"sas.join_text({', '.join([quoted(between), *written])})"), 200, False)
            case (("coalesce" | "coalescec"), _):
                parts = [self.words(a, exact) for a in args]
                code = Code(f"sas.first_filled({', '.join(p.column for p in parts)})")
                return Words(code, max(p.longest for p in parts), any(p.blanks for p in parts))
            case "put", (a, Format(fmt)):
                return self.put(a, fmt, exact)
            case "input", (a, Format(informat)):
                _, size, _ = split_format(informat)
                w = self.words(a)
                cut = f"F.substring(F.ltrim({w.column}), 1, {size or w.longest})"
                return Words(Code(cut), size or w.longest, True)
        raise Unsupported(f"the function {name.upper()}")

    def put(self, a: Expr, fmt: str, exact: bool) -> Words:
        size = width(fmt, self.formats)
        own = fmt.split(".")[0].lstrip("$")
        if own in self.formats:
            argument = self.plain(a) if self.is_text(a) else self.column(a)
            code = f"format_{own}({f'F.lit({argument.text})' if argument.literal else argument.text})"
            return Words(Code(f"sas.pad({code}, {size})") if exact else Code(code), size, exact)
        if self.is_text(a):
            w = self.words(a)
            cut = w.column if w.longest <= size else f"F.substring({w.column}, 1, {size})"
            return Words(
                Code(f"sas.pad({cut}, {size})") if exact else Code(cut),
                size,
                exact or w.blanks or w.longest > size,
            )
        column = self.column(a).text
        base, _, decimals = split_format(fmt)
        if base in ("", "f"):
            tail = f", {decimals}" if decimals else ""
            return Words(Code(f"sas.put_number({column}, {size}{tail})"), size, False)
        if base in ("best", "z"):
            return Words(
                Code(f"sas.put_{'best' if base == 'best' else 'zeros'}({column}, {size})"), size, False
            )
        return Words(Code(f"sas.put_date({column}, {quoted(_date_format(fmt, size))}, {size})"), size, False)

    # ---- values that are stored ------------------------------------------------------------
    def value(self, x: Expr, into: Column | None = None, name: str = "") -> str:
        """An expression as a value for a variable: cut to its length, numbers as doubles."""
        if self.is_text(x):
            if into is not None and not into.is_text:
                raise Unsupported(f"storing text in the number {name}")
            w = self.words(x)
            if into is None:
                return self.plain(x).text
            if isinstance(x, Str):
                kept = x.value[: into.length].rstrip(" ")
                if kept != x.value.rstrip(" "):
                    self.note(f"'{x.value}' is cut to '{kept}': {name} has length {into.length}.")
                return quoted(kept)
            if w.longest > into.length:
                self.note(f"Longer text is cut: {name} has length {into.length}.")
                return f"sas.fit({w.code.text}, {into.length})"
            return f"F.rtrim({w.code.text})" if w.blanks else w.code.text
        if into is not None and into.is_text:
            raise Unsupported(f"storing a number in the text variable {name}")
        c = self.number(x)
        return self.floating(c) if c.literal else c.text


def _joined(x: Expr) -> list[Expr]:
    return [*_joined(x.a), *_joined(x.b)] if isinstance(x, Binary) and x.op == "||" else [x]


def _filled(x: Expr) -> set[str]:
    """Variables that cannot be missing where this condition holds."""
    match x:
        case Binary("and", a, b):
            return _filled(a) | _filled(b)
        case Unary("not", Call("missing", (Var(name),))) | Binary("^=" | ">", Var(name), Num(None)):
            return {name}
        case Binary(">" | ">=" | "=", Var(name), Num(value)) if value is not None:
            return {name}
        case Binary("<" | "<=", Num(value), Var(name)) if value is not None:
            return {name}
    return set()


def filled_unless(x: Expr) -> set[str]:
    """Variables that cannot be missing where this condition does not hold."""
    match x:
        case Binary("or", a, b):
            return filled_unless(a) | filled_unless(b)
        case Call("missing", (Var(name),)) | Binary("=" | "<=", Var(name), Num(None)):
            return {name}
        case Binary("<" | "<=", Var(name), Num(value)) if value is not None:
            return {name}
    return set()


def _interval(text: str) -> str:
    name = text.strip().lower()
    if name not in ("day", "week", "month", "qtr", "year"):
        raise Unsupported(f"the interval {text!r}")
    return quoted(name)


def _date_format(fmt: str, size: int) -> str:
    from .semantics import PATTERNS

    base, _, _ = split_format(fmt)
    if f"{base}{size}" not in PATTERNS:
        raise Unsupported(f"the format {fmt}")
    return f"{base}{size}"
