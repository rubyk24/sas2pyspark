"""Every program is converted, run next to the original on difficult data, and has to give the same rows.

TRIALS sets how many data sets each program gets. The published page was made with more."""

import os

import pytest

from conftest import PROGRAMS
from sas2pyspark.compiler import convert
from sas2pyspark.prove import explain, prove, prove_other
from sas2pyspark.report import read_given, tables_made
from snippets import INPUTS, SNIPPETS

TRIALS = int(os.environ.get("TRIALS", "8"))


@pytest.mark.parametrize("path", sorted(PROGRAMS.glob("*.sas")), ids=lambda p: p.stem)
def test_program(spark, path):
    source = path.read_text()
    given = read_given(path, source)
    assert not convert(source, given).open
    proof = prove(spark, source, TRIALS, given=given)
    assert proof.holds, explain(proof.difference)


@pytest.mark.parametrize("name", SNIPPETS)
def test_small_program(spark, name):
    source = INPUTS + SNIPPETS[name]
    assert not convert(source).open
    proof = prove(spark, source, TRIALS)
    assert proof.holds, explain(proof.difference)


@pytest.mark.parametrize("path", sorted((PROGRAMS / "first_try").glob("*.py")), ids=lambda p: p.stem)
def test_a_quick_conversion_is_found_out_with_a_few_rows(spark, path):
    source, code = (PROGRAMS / f"{path.stem}.sas").read_text(), path.read_text()
    proof = prove_other(spark, source, code, tables_made(code), 25)
    assert proof.difference is not None and not proof.difference.error
    assert sum(len(t.rows) for t in proof.difference.inputs.values()) <= 6
