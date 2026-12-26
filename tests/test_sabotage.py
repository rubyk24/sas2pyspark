"""Does the prover notice mistakes? Each test breaks one rule of the Spark side, in the way people
usually get it wrong, and expects a program to fail because of it."""

import pytest
from pyspark.sql import Window
from pyspark.sql import functions as F

from conftest import PROGRAMS
from sas2pyspark import semantics as sas
from sas2pyspark.prove import prove
from snippets import INPUTS, SNIPPETS

BROKEN = {
    "a comparison with a missing number is false": ("claim_sizes", "lt", lambda a, b: sas._col(a) < sas._col(b)),
    "missing is not equal to missing": ("sql_numbers_join", "eq", lambda a, b: sas._col(a) == sas._col(b)),
    "text is not cut": ("text_lengths", "fit", lambda x, length: x),
    "a variable has no blanks at its end": ("names_and_codes", "pad", lambda x, length: x),
    "trim leaves nothing of an empty text": ("names_and_codes", "trim", lambda x: F.trim(x)),
    "missing text stays NULL": ("stack", "text", lambda x: x),
    "a sum over nothing is missing": ("running_totals", "running_sum", lambda x, w, start=0.0: start + F.sum(x).over(w)),
    "a missing amount does not spoil a total": (
        "running_totals", "running_total", lambda x, w, start=0.0, when=None: sas.running_sum(x, w, start),
    ),
    "a value that was set to missing counts as not set": (
        "last_known_or_missing", "last_known", lambda c, x, w, start: F.coalesce(F.last(F.when(c, x), ignorenulls=True).over(w), start),
    ),
    "rows are numbered without their order in the file": (
        "latest_claim", "by", lambda order: [F.col(o.split()[0]) for o in order if o != "_seq"] or [F.lit(0)],
    ),
    "missing values are sorted last": (
        "sort_nodupkey_two", "first_of_each", lambda df, keys, order: df.dropDuplicates(list(keys)),
    ),
    "a merge is a join": (
        "side_by_side", "merge",
        lambda sides, keys, orders: sas.lookup(sides, keys).withColumn("_row", F.lit(1)),
    ),
    "halves are rounded to even": ("rounding", "round_to", lambda x, unit=1: F.bround(x / unit) * unit),
    "INT rounds down": ("rounding", "whole", lambda x: F.floor(x).cast("double")),
    "a year is 365 days": ("dates", "intck", lambda i, a, b: F.floor((b - a) / {"week": 7, "year": 365}.get(i, 30)) * 1.0),
    "a loop may run backwards": (
        "loop_backwards_range", "counter",
        lambda a, b, s=1: F.transform(F.sequence(sas._col(a).cast("int"), sas._col(b).cast("int")), lambda k: k * 1.0),
    ),
    "a length of zero is nothing": ("dynamic_substr", "substr", lambda x, a, n=None: F.substr(x, sas._col(a).cast("int"), sas._col(n or 99).cast("int"))),
    "several delimiters are several words": (
        "names_and_codes", "scan", lambda x, n, d=" ": F.coalesce(F.try_element_at(F.split(x, "[ ,]"), F.lit(n)), F.lit("")),
    ),
    "LAG stops at the group": (
        "lag_plain", "previous", lambda x, w: F.lag(x).over(Window.partitionBy("id").orderBy("_seq")),
    ),
}  # fmt: skip


def source_of(name: str) -> str:
    return INPUTS + SNIPPETS[name] if name in SNIPPETS else (PROGRAMS / f"{name}.sas").read_text()


@pytest.mark.parametrize("mistake", BROKEN)
def test_the_prover_notices(spark, monkeypatch, mistake):
    program, function, broken = BROKEN[mistake]
    monkeypatch.setattr(sas, function, broken)
    proof = prove(spark, source_of(program), 25)
    assert proof.difference is not None, "nobody noticed"
