"""Every function in both worlds, on a grid of awkward values: `functions.py` and `semantics.py` were
written separately, and must still agree."""

import datetime as dt
import itertools

import pytest

from sas2pyspark.compiler import convert
from sas2pyspark.engine import Table
from sas2pyspark.functions import from_date
from sas2pyspark.inputs import inputs_of
from sas2pyspark.parser import parse
from sas2pyspark.prove import Prover, explain

NUMBERS = [
    None, 0.0, -0.0, 0.5, -0.5, 1.5, 2.5, -2.5, 2.675, 1.005, -2.675, 0.045, -0.001, 1e-13, 2.9999999999999996, 0.1 + 0.2,
    7.0, -7.0, 12.345678, 99.995, 1234567.891, 1e9, -1e9,
]  # fmt: skip
TEXTS = [
    "", "a", " a", "a b", "a  b", "A-1", "-A-", "x,y", "x, y", ",", "0042", "12.5", "1,234.5", "$20", "1e3", ".5", "-3",
    "+7", "1 2", "abcdefghij", "2024-02-29", "2023-02-29", "20240131", "01/31/2024", "29FEB2024", "5jan2023", "tab.dot",
]  # fmt: skip
DAYS = [
    None, *(from_date(dt.date.fromisoformat(d)) for d in (
        "1959-12-31", "1960-01-01", "1960-01-02", "1960-01-03", "1999-12-31", "2000-02-29", "2023-12-31", "2024-01-01",
        "2024-01-31", "2024-02-28", "2024-02-29", "2024-03-01", "2024-03-31", "2024-06-30", "2024-10-01", "2024-12-31",
    )),
]  # fmt: skip

ONE_NUMBER = [
    "abs(x)", "int(x)", "floor(x)", "ceil(x)", "round(x)", "round(x, 0.1)", "round(x, 0.01)", "round(x, 5)", "round(x, 100)",
    "sqrt(x)", "log(x)", "exp(x / 1000)", "x ** 2", "x ** 0.5", "1 / x", "missing(x)", "put(x, 14.2)", "put(x, best12.)",
    "catx('/', x, 'z')", "-x", "x = 0", "x < 0", "x in (0, 7, .)",
]  # fmt: skip
TWO_NUMBERS = [
    "x + y", "x - y", "x * y", "x / y", "mod(x, y)", "sum(x, y)", "mean(x, y)", "min(x, y)", "max(x, y)", "n(x, y)",
    "nmiss(x, y)", "coalesce(x, y)", "x < y", "x <= y", "x = y", "x ne y", "x >= y", "x > y", "x and y", "x or y", "not x",
]  # fmt: skip
ONE_TEXT = [
    "upcase(t)", "lowcase(t)", "strip(t)", "left(t) || '|'", "trim(t) || '|'", "t || '|'", "length(t)", "missing(t)",
    "compress(t)", "compress(t, '-,')", "substr(t, 2)", "substr(t, 1, 3)", "substr(t, 3, 2) || '|'", "scan(t, 1)", "scan(t, 2)",
    "scan(t, -1)", "scan(t, 1, ',')", "scan(t, 2, '-')", "tranwrd(t, 'a', 'zz')", "tranwrd(t, '-', '')", "index(t, 'a')",
    "index(t, 'b ')", "coalescec(t, 'none')", "cats(t, t)", "input(t, 10.)", "input(t, comma10.)", "input(t, 3.)",
    "input(t, yymmdd10.)", "input(t, mmddyy10.)", "input(t, date9.)", "put(t, $4.) || '|'", "t = 'a'", "t < 'b'", "t in ('', 'A-1')",
]  # fmt: skip
ONE_DAY = [
    "year(d)", "month(d)", "day(d)", "qtr(d)", "weekday(d)", "put(d, date9.)", "put(d, date7.)", "put(d, mmddyy10.)",
    "put(d, yymmdd10.)", "put(d, yymmn6.)", "put(d, monyy7.)", "mdy(month(d), 31, year(d))",
    *(f"intnx('{i}', d, {n}, '{side}')" for i in ("day", "week", "month", "qtr", "year") for n in (-13, 0, 1) for side in "be"),
    *(f"intnx('{i}', d, {n}, 's')" for i in ("month", "qtr", "year") for n in (-1, 1, 11)),
]  # fmt: skip
TWO_DAYS = [f"intck('{i}', d, e)" for i in ("day", "week", "month", "qtr", "year")]


@pytest.mark.parametrize(
    ("columns", "values", "expressions"),
    [
        ("x 8", [(v,) for v in NUMBERS], ONE_NUMBER),
        ("x 8, y 8", list(itertools.product(NUMBERS, NUMBERS)), TWO_NUMBERS),
        ("t $10", [(v,) for v in TEXTS], ONE_TEXT),
        ("d 8", [(v,) for v in DAYS], ONE_DAY),
        ("d 8, e 8", list(itertools.product(DAYS, DAYS)), TWO_DAYS),
    ],
    ids=["one number", "two numbers", "one text", "one date", "two dates"],
)
def test_both_versions_agree(spark, columns, values, expressions):
    body = "\n".join(f"r{i} = {x};" for i, x in enumerate(expressions))
    source = f"/* input a: {columns} */ data o; set a;\n{body}\nrun;"
    names = inputs_of(source)["a"].columns
    given = {"a": Table(names, [dict(zip(names, v, strict=True)) for v in values])}
    difference, compared = Prover(spark, parse(source), convert(source)).check(given)
    if difference:
        wrong = [
            f"{expressions[i]}: SAS {a[i + len(names)]!r}, Spark {b[i + len(names)]!r}, for {a[: len(names)]}"
            for a, b in zip(
                sorted(difference.missing, key=str), sorted(difference.extra, key=str), strict=False
            )
            for i in range(len(expressions))
            if a[i + len(names)] != b[i + len(names)]
        ]
        pytest.fail("\n".join(wrong[:12]) or explain(difference))
    assert compared == len(values)
