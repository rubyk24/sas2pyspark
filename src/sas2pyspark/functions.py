"""SAS functions in plain Python, for the reference engine.

Numbers are floats and a missing number is None. Text arrives the way SAS holds it, filled up with
blanks to the length of its variable, because some functions show those blanks and others drop
them. The Spark versions are in `semantics.py`, written separately on purpose.
"""

from __future__ import annotations

import datetime as dt
import math
import re
from decimal import ROUND_HALF_UP, Decimal

from .errors import Unsupported
from .tree import ValueFormat

EPOCH = dt.date(1960, 1, 1)
MONTHS = ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"]
NUMBER = re.compile(r"[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?")
DELIMITERS = " .<(+&!$*);^-/,%|"

Value = float | str | None


def to_date(n: float | None) -> dt.date | None:
    return None if n is None else EPOCH + dt.timedelta(days=math.floor(n))


def from_date(d: dt.date) -> float:
    return float((d - EPOCH).days)


def best(x: float | None) -> str:
    """A number as SAS shows it when it is joined to text."""
    if x is None:
        return "."
    if x == int(x) and abs(x) < 1e12:
        return str(int(x))
    return f"{Decimal(repr(x)).quantize(Decimal('1e-10'), ROUND_HALF_UP):f}".rstrip("0").rstrip(".")


def as_text(v: Value) -> str:
    return v.strip(" ") if isinstance(v, str) else best(v)


def _blank(v: Value) -> bool:
    return v is None or (isinstance(v, str) and not v.strip(" "))


def _settle(x: float) -> float:
    """SAS treats a number within 1e-12 of a whole number as that whole number."""
    near = float(round(x))
    return near if abs(x - near) < 1e-12 else x


def _numbers(args) -> list[float]:
    return [a for a in args if a is not None]


def _round(x, unit=1.0):
    if x is None or unit is None:
        return None
    step = Decimal(repr(abs(unit)))
    whole = (abs(Decimal(repr(x))) / step).quantize(Decimal(1), ROUND_HALF_UP)
    return float(math.copysign(1, x) * float(whole * step))


def _whole(cut):
    return lambda x: None if x is None else float(cut(_settle(x)))


def _substr(s, start, length=None):
    if start is None or int(start) < 1:
        return ""
    rest = s[int(start) - 1 :]
    # A length of zero or less is not "nothing": SAS then takes the rest of the text.
    return rest if length is None or int(length) <= 0 else rest[: int(length)]


def _scan(s, n, delimiters=DELIMITERS):
    words, word = [], ""
    for c in s:
        if c in delimiters:
            if word:
                words.append(word)
            word = ""
        else:
            word += c
    if word:
        words.append(word)
    i = int(n)
    if i == 0 or abs(i) > len(words):
        return ""
    return words[i - 1] if i > 0 else words[i]


def _mdy(m, d, y):
    if None in (m, d, y):
        return None
    try:
        return from_date(dt.date(int(y), int(m), int(d)))
    except ValueError:
        return None


def _index_of(interval: str, d: dt.date) -> int:
    """A number that grows by one at every boundary of the interval."""
    match interval:
        case "day":
            return d.toordinal()
        case "week":
            return d.toordinal() // 7  # ordinal 7 is a Sunday, where a SAS week starts
        case "month":
            return d.year * 12 + d.month - 1
        case "qtr":
            return d.year * 4 + (d.month - 1) // 3
        case "year":
            return d.year
    raise Unsupported(f"the interval {interval!r}")


def _intck(interval, a, b):
    if a is None or b is None:
        return None
    name = interval.strip().lower()
    return float(_index_of(name, to_date(b)) - _index_of(name, to_date(a)))


def _first_of(year: int, month_index: int) -> dt.date:
    return dt.date(year + month_index // 12, month_index % 12 + 1, 1)


def _intnx(interval, d, n, alignment="b"):
    if d is None or n is None:
        return None
    name, day, n = interval.strip().lower(), to_date(d), int(n)
    where = alignment.strip().lower()[:1]
    if name == "day":
        return from_date(day + dt.timedelta(days=n))
    if name == "week":
        start = day - dt.timedelta(days=day.isoweekday() % 7) + dt.timedelta(days=7 * n)
        length = 7
    else:
        months = {"month": 1, "qtr": 3, "year": 12}.get(name)
        if not months:
            raise Unsupported(f"the interval {interval!r}")
        begin = (day.month - 1) // months * months
        start = _first_of(day.year, begin + n * months)
        length = (_first_of(day.year, begin + (n + 1) * months) - start).days
    if where == "b":
        return from_date(start)
    if where == "e":
        return from_date(start + dt.timedelta(days=length - 1))
    if where == "s" and name != "week":
        target = _first_of(day.year, day.month - 1 + n * months)
        last = (_first_of(target.year, target.month) - target).days
        return from_date(target.replace(day=min(day.day, last)))
    raise Unsupported(f"alignment {alignment!r} for {interval!r}")


def _qtr(d):
    return None if d is None else float((to_date(d).month - 1) // 3 + 1)


def _part(name):
    return lambda d: None if d is None else float(getattr(to_date(d), name))


def _guard(f, allowed):
    return lambda x: None if x is None or not allowed(x) else float(f(x))


FUNCTIONS = {
    "abs": lambda x: None if x is None else abs(x),
    "int": _whole(math.trunc),
    "floor": _whole(math.floor),
    "ceil": _whole(math.ceil),
    "round": _round,
    "mod": lambda a, b: None if None in (a, b) or b == 0 else math.fmod(a, b),
    "exp": _guard(math.exp, lambda x: x < 700),
    "log": _guard(math.log, lambda x: x > 0),
    "sqrt": _guard(math.sqrt, lambda x: x >= 0),
    "sum": lambda *a: math.fsum(_numbers(a)) if _numbers(a) else None,
    "mean": lambda *a: math.fsum(_numbers(a)) / len(_numbers(a)) if _numbers(a) else None,
    "min": lambda *a: min(_numbers(a), default=None),
    "max": lambda *a: max(_numbers(a), default=None),
    "n": lambda *a: float(len(_numbers(a))),
    "nmiss": lambda *a: float(len(a) - len(_numbers(a))),
    "coalesce": lambda *a: next((x for x in a if not _blank(x)), "" if isinstance(a[0], str) else None),
    "coalescec": lambda *a: next((x for x in a if not _blank(x)), ""),
    "missing": lambda x: float(_blank(x)),
    "substr": _substr,
    "scan": _scan,
    "index": lambda s, part: float(s.find(part) + 1),
    "length": lambda s: float(max(1, len(s.rstrip(" ")))),
    "upcase": str.upper,
    "lowcase": str.lower,
    "trim": lambda s: s.rstrip(" ") or " ",  # TRIM leaves one blank of an empty text, STRIP none
    "strip": lambda s: s.strip(" "),
    "left": lambda s: s.lstrip(" ").ljust(len(s)),
    "compress": lambda s, chars=" ": "".join(c for c in s if c not in (chars or " ")),
    "tranwrd": lambda s, old, new: s.replace(old, new or " ") if old else s,
    "cats": lambda *a: "".join(as_text(x) for x in a),
    "catx": lambda sep, *a: sep.join(t for t in (as_text(x) for x in a) if t),
    "year": _part("year"),
    "month": _part("month"),
    "day": _part("day"),
    "qtr": _qtr,
    "weekday": lambda d: None if d is None else float(to_date(d).isoweekday() % 7 + 1),
    "mdy": _mdy,
    "intck": _intck,
    "intnx": _intnx,
}


_DATES = {
    "mmddyy10": "%m/%d/%Y",
    "ddmmyy10": "%d/%m/%Y",
    "yymmdd10": "%Y-%m-%d",
    "yymmddn8": "%Y%m%d",
    "yymmn6": "%Y%m",
    "year4": "%Y",
}


def split_format(fmt: str) -> tuple[str, int | None, int]:
    """date9. → ("date", 9, 0) and 8.2 → ("", 8, 2)"""
    own, _, decimals = fmt.lstrip("$").partition(".")
    base = own.rstrip("0123456789")
    size = own[len(base) :]
    return base, int(size) if size else None, int(decimals or 0)


def put(value: Value, fmt: str, formats: dict[str, ValueFormat], size: int) -> str:
    """A value as text, exactly as wide as the format: numbers on the right, text on the left."""
    own = fmt.split(".")[0].lstrip("$")
    if own in formats:
        text = label(value, formats[own])
        plain = not isinstance(value, str) and text == best(value)
        return text.rjust(size) if plain else text[:size].ljust(size)
    if isinstance(value, str):
        return value[:size].ljust(size)
    if value is None:
        return ".".rjust(size)
    base, _, decimals = split_format(fmt)
    value = value or 0.0  # no minus sign for a zero
    if base in ("", "f"):
        text = f"{Decimal(repr(value)).quantize(Decimal(1).scaleb(-decimals), ROUND_HALF_UP):f}"
    elif base == "best":
        text = best(value)
    elif base == "z":
        text = f"{int(Decimal(repr(value)).quantize(Decimal(1), ROUND_HALF_UP)):0{size}d}"
    else:
        d = to_date(value)
        month = MONTHS[d.month - 1]
        if base == "date" and size in (7, 9):
            text = f"{d.day:02d}{month}{d.year}" if size == 9 else f"{d.day:02d}{month}{d.year % 100:02d}"
        elif own == "monyy7":
            text = f"{month}{d.year}"
        elif own in _DATES:
            text = d.strftime(_DATES[own])
        else:
            raise Unsupported(f"the format {fmt}")
    if len(text) > size:
        raise Unsupported(f"{text} does not fit into the format {fmt}")
    return text.rjust(size)


def label(value: Value, fmt: ValueFormat) -> str:
    value = value.rstrip(" ") if isinstance(value, str) else value
    for low, open_low, high, open_high, text in fmt.ranges:
        if value is None or value == "":
            if low == value == high and not (low is None and isinstance(value, str)):
                return text
            continue
        above = low is None or value > low or (value == low and not open_low)
        below = high is None or value < high or (value == high and not open_high)
        if above and below:
            return text
    if fmt.other is not None:
        return fmt.other
    return value if isinstance(value, str) else best(value)


def read(text: str, informat: str) -> Value:
    """INPUT(): text to a number or a date. What cannot be read is missing."""
    base, size, decimals = split_format(informat)
    if informat.startswith("$"):
        return text.lstrip(" ")[:size]
    text = text[:size].strip()
    if decimals:
        raise Unsupported(f"the informat {informat}")
    try:
        if base in ("", "best", "f", "comma"):
            text = text.replace(",", "").replace("$", "") if base == "comma" else text
            return float(text) if NUMBER.fullmatch(text) else None
        patterns = {
            "yymmdd": ("%Y-%m-%d", "%Y%m%d"),
            "mmddyy": ("%m/%d/%Y", "%m%d%Y"),
            "ddmmyy": ("%d/%m/%Y", "%d%m%Y"),
            "date": ("%d%b%Y",),
        }
        if base in patterns:
            for pattern in patterns[base]:
                try:
                    return from_date(dt.datetime.strptime(text, pattern).date())
                except ValueError:
                    continue
            return None
    except ValueError:
        return None
    raise Unsupported(f"the informat {informat}")
