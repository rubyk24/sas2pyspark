"""Test data that looks for trouble.

Random rows rarely find a bad conversion, because the difference between SAS and Spark hides in
special places: missing values, ties, repeated keys, and values right at the border of a
condition. So the program is read first, and the data is made around what it compares.
"""

from __future__ import annotations

import datetime as dt
import random

from .engine import Table
from .functions import EPOCH, from_date
from .inputs import Input, is_date
from .layout import Column
from .tree import (
    Binary,
    Call,
    DataStep,
    Expr,
    Format,
    In,
    Means,
    Num,
    Select,
    Sort,
    Step,
    Str,
    Transpose,
    ValueFormat,
    Var,
    expressions,
    statements,
    walk,
)  # fmt: skip

_NUMBERS = [0.0, 1.0, -1.0, 2.0, 5.0, 10.0, 100.0, 0.005, 2.675, 99.995, 1234.56, -20.5]
_WORDS = ["ab cd", "Smith, John", "x", "0042", "A-B-C", "Zz 9", " lead", "a.b"]


def all_expressions(steps: list[Step]) -> list[Expr]:
    out: list[Expr | None] = []
    for s in steps:
        match s:
            case DataStep():
                out += [s.where, *(d.where for d in s.inputs)]
                out += [x for t in statements(s.body) for x in expressions(t)]
            case Means():
                out += [s.where, s.data.where]
            case Sort():
                out += [s.data.where, s.out.where]
            case Select():
                out += [x for x, _ in s.columns] + [s.where, s.having, *(j.on for j in s.joins)]
    return [x for x in out if x is not None]


class Maker:
    """Makes inputs for one program."""

    def __init__(self, steps: list[Step], inputs: dict[str, Input]):
        self.inputs = inputs
        self.near: dict[str, set] = {}  # variable → values the program compares it with
        self.read_as: dict[str, str] = {}  # text variable → informat it is read with
        self.keys: set[str] = set()
        formats = {s.name: s for s in steps if isinstance(s, ValueFormat)}
        for x in all_expressions(steps):
            for part in walk(x):
                self.learn(part, formats)
        for s in steps:
            match s:
                case DataStep() | Sort():
                    self.keys |= {n for n, _ in s.by}
                case Means():
                    self.keys |= {n for n, _ in s.by} | set(s.classes)
                case Transpose():
                    self.keys |= {n for n, _ in s.by} | {s.id}
                case Select():
                    self.keys |= {g.name for g in s.group if isinstance(g, Var)}
                    for j in s.joins:
                        self.keys |= {p.name for p in walk(j.on) if isinstance(p, Var)} if j.on else set()

    def learn(self, x: Expr, formats: dict[str, ValueFormat]) -> None:
        match x:
            case Binary("=" | "^=" | "<" | "<=" | ">" | ">=", Var(name), Num(v) | Str(v)) if v is not None:
                self.near.setdefault(name, set()).add(v)
            case Binary("=" | "^=" | "<" | "<=" | ">" | ">=", Num(v) | Str(v), Var(name)) if v is not None:
                self.near.setdefault(name, set()).add(v)
            case In(Var(name), values):
                self.near.setdefault(name, set()).update(v.value for v in values if v.value is not None)
            case Call("put", (Var(name), Format(fmt))) if fmt.split(".")[0].lstrip("$") in formats:
                for low, _, high, _, _ in formats[fmt.split(".")[0].lstrip("$")].ranges:
                    self.near.setdefault(name, set()).update(v for v in (low, high) if v is not None)
            case Call("input", (Var(name), Format(fmt))):
                self.read_as[name] = fmt

    # ---- one column ------------------------------------------------------------------------
    def number(self, r: random.Random, name: str, c: Column) -> float | None:
        if r.random() < 0.12:
            return None
        near = [v for v in self.near.get(name, ()) if isinstance(v, float)]
        if is_date(c.format):
            return self.day(r, near)
        if name in self.keys:
            return float(r.randint(1, 4))
        if near and r.random() < 0.6:
            return r.choice(near) + r.choice([0, 0, 0, 1, -1, 0.01, -0.01])
        if r.random() < 0.3:
            return r.choice(_NUMBERS)
        return round(r.uniform(-50, 3000), 2) if r.random() < 0.5 else float(r.randint(0, 12))

    @staticmethod
    def day(r: random.Random, near: list[float]) -> float:
        if near and r.random() < 0.4:
            return r.choice(near) + r.choice([0, 0, 1, -1, 30, -30, 365])
        if r.random() < 0.3:  # where months, quarters and leap years end
            days = [
                "2023-12-31",
                "2024-01-01",
                "2024-01-31",
                "2024-02-29",
                "2024-03-01",
                "2023-02-28",
                "2024-12-31",
            ]
            return from_date(dt.date.fromisoformat(r.choice(days)))
        return from_date(dt.date(2023, 11, 1)) + r.randint(0, 200)

    def text(self, r: random.Random, name: str, c: Column) -> str:
        if r.random() < 0.1:
            return ""
        if name in self.read_as:
            return self.readable(r, self.read_as[name])[: c.length].rstrip(" ")
        near = [v for v in self.near.get(name, ()) if isinstance(v, str)]
        if near and r.random() < 0.7:
            v = r.choice(near)
            v = r.choice([v, v, v, v.lower(), v.upper(), v + "x"])
        elif name in self.keys:
            v = self.code(r.randint(0, 11), c.length)
        else:
            v = r.choice([*_WORDS, "".join(r.choice("ABC xyz019") for _ in range(c.length))])
        return v[: c.length].rstrip(" ")

    @staticmethod
    def readable(r: random.Random, informat: str) -> str:
        if r.random() < 0.15:
            return r.choice(["abc", ".", "12a", "-", "99/99/9999"])
        day = EPOCH + dt.timedelta(days=int(Maker.day(r, [])))
        for start, pattern in {
            "yymmdd": "%Y-%m-%d",
            "mmddyy": "%m/%d/%Y",
            "ddmmyy": "%d/%m/%Y",
            "date": "%d%b%Y",
        }.items():
            if informat.startswith(start):
                return day.strftime(pattern).upper()
        return r.choice(["0", "7", "-3", "12.5", "1,234.50", "$20", "0042", "1e3"])

    @staticmethod
    def code(n: int, length: int) -> str:
        """The same small set of codes in every table, so that keys meet and repeat."""
        return (f"{'ABC'[n % 3]}{n // 3 + 1}" if length > 1 else "ABCDEFGHIJKL"[n])[:length]

    # ---- whole tables ----------------------------------------------------------------------
    def table(self, r: random.Random, given: Input, rows: int) -> Table:
        out = []
        seen = set()
        for n in range(rows):
            row = {
                name: self.text(r, name, c) if c.is_text else self.number(r, name, c)
                for name, c in given.columns.items()
            }
            self.pair_up(r, row, given)
            if given.key:
                if (
                    len(given.key) == 1
                    and given.key[0] not in self.keys
                    and given.columns[given.key[0]].is_text
                ):
                    row[given.key[0]] = f"{n + 1:0{min(3, given.columns[given.key[0]].length)}d}"
                key = tuple(row[k] for k in given.key)
                if key in seen:
                    continue
                seen.add(key)
            out.append(row)
        r.shuffle(out)
        return Table(dict(given.columns), out)

    @staticmethod
    def pair_up(r: random.Random, row: dict, given: Input) -> None:
        """Most periods end after they start, and many touch or overlap each other."""
        for name in row:
            if not is_date(given.columns[name].format) or "start" not in name:
                continue
            end = name.replace("start", "end")
            if end in row and row[name] is not None and row[end] is not None and r.random() < 0.9:
                row[end] = row[name] + r.choice([-1, 0, 0, 1, 5, 13, 30, 31, 45, 90])

    def tables(self, seed: int, rows: int) -> dict[str, Table]:
        r = random.Random(seed)
        return {name: self.table(r, given, rows) for name, given in self.inputs.items()}


def sizes(trials: int) -> list[int]:
    """Nothing at all, a single row, a few rows, and then full tables."""
    start = [0, 1, 2, 5]
    return [start[i] if i < len(start) else [30, 60, 120][i % 3] for i in range(trials)]
