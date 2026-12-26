"""Which translation is chosen, what the code says about it, and what is refused."""

import pytest

from conftest import PROGRAMS
from sas2pyspark.compiler import convert
from sas2pyspark.report import read_given

A = "/* input a: id $3, g 8, x 8, t $6, d date9. */ /* input b: id $3 key, z 8, w $5 */ /* input c: id $3, v 8 */\n"
SORTED = "proc sort data=a; by id d; run; proc sort data=b; by id; run; proc sort data=c; by id; run;\n"


def how(code: str) -> list[str]:
    return [p.how for p in convert(A + code).pieces if p.how != "nothing"]


@pytest.mark.parametrize(
    ("code", "expected"),
    [
        ("data o; set a; k = x + 1; run;", ["columns"]),
        ("data o; set a; retain k; k = x; run;", ["columns"]),  # RETAIN, but nothing is carried
        (SORTED + "data o; set a; by id; if last.id; run;", ["columns"]),
        (SORTED + "data o; set a; by id; if first.id then s = 0; s + x; run;", ["windows"]),
        (SORTED + "data o; set a; by id; p = lag(x); if first.id then p = .; run;", ["windows"]),
        (
            SORTED + "data o; set a; by id; retain p; if first.id then p = .; k = d - p; p = d; run;",
            ["windows"],
        ),
        (SORTED + "data o; set a; by id; if first.id then s = 0; s + x; if s > 9 then s = 0; run;", ["fold"]),
        ("data o; set a; if x > 0 then k = lag(x); run;", ["fold"]),
        (SORTED + "data o; merge a(in=p) b; by id; if p; run;", ["join"]),
        (SORTED + "data o; merge a c; by id; run;", ["columns"]),  # several rows on both sides
        ("proc means data=a nway noprint; class g; var x; output out=o sum=s; run;", ["summary"]),
    ],
)
def test_the_simplest_translation_is_chosen(code, expected):
    assert how(code) == expected


def test_windows_start_again_where_the_program_does():
    code = convert(A + SORTED + "data o; set a; by id; if first.id then s = 0; s + x; run;").code
    assert 'sas.group(["id"], ["d", "_seq"])' in code
    code = convert(A + "data o; set a; s + x; run;")
    assert "sas.group([]," in code.code and any("one machine" in n for p in code.pieces for n, _ in p.notes)


def test_the_order_of_rows_is_only_carried_where_it_counts():
    assert "_seq" not in convert(A + "data o; set a; k = x; run;").code
    code = convert(A + "data o; set a; k = x; run; data p; set o; q = lag(k); run;").code
    assert "numbered=True" in code and code.count('"_seq"') >= 2


def test_sorting_is_no_work_of_its_own():
    code = convert(A + "proc sort data=a; by x; run; data o; set a; run;").code
    assert "orderBy" not in code and "PROC SORT a by x" in code


def test_a_join_that_relies_on_a_key_checks_it():
    code = convert(A + SORTED + "data o; merge a(in=p) b; by id; if p; run;").code
    assert 'sas.with_key(sas.prepare(tables["b"]' in code.replace("\n", "").replace("        ", "")
    assert "with_key" not in convert(A + "data o; set a; run;").code


@pytest.mark.parametrize(
    ("code", "note"),
    [
        ("data o; set a; if x < 5 then k = 1; run;", "A missing x counts as smaller"),
        ("data o; set a; if 5 > x then k = 1; run;", "A missing x counts as smaller"),
        ("data o; set a; if x > 1 then k = 'no'; else k = 'maybe'; run;", "'maybe' is cut to 'ma'"),
        ("data o; set a; length k $2; k = t; run;", "Longer text is cut: k has length 2"),
        (SORTED + "data o; merge a(rename=(x=z)) b; by id; run;", "z is in more than one data set"),
        ("data o; set a; retain s 0; s = s + x; run;", "One missing value makes s missing"),
        (
            "proc sql; create table o as select id, x, sum(x) as s from a group by id; quit;",
            "put back on every row",
        ),
        (
            "proc means data=a noprint; class g; var x; output out=o sum=s; run;",
            "leaves out rows where g is missing",
        ),
    ],
)
def test_the_traps_are_pointed_out(code, note):
    converted = convert(A + code)
    assert any(note in text for p in converted.pieces for text, _ in p.notes)
    assert f"! {note.split(' is ')[0]}" in converted.code or note in converted.code or "more than one" in note


@pytest.mark.parametrize(
    "code",
    [
        "data o; set a; if x ne . and x < 5 then k = 1; run;",
        "data o; set a; if x = . then k = 0; else if x < 5 then k = 1; run;",
        "data o; set a; if x > 5 then k = 1; run;",
    ],
)
def test_no_warning_where_a_missing_value_is_ruled_out(code):
    assert not any("counts as smaller" in text for p in convert(A + code).pieces for text, _ in p.notes)


@pytest.mark.parametrize(
    ("code", "reason"),
    [
        ("data o; set a; do while (x > 1); x = x / 2; end; run;", "DO WHILE"),
        ("data o; set a; k = today(); run;", "gives another answer every time"),
        ("data o; set a; k = soundex(t); run;", "the function SOUNDEX"),
        ("data o; set a; k = x || t; run;", "joining a number"),
        ("data o; set a; if t then k = 1; run;", "text as a condition"),
        ("data o; set a; k = nothing + 1; run;", "nothing is never given a value"),
        ("data o; set zzz; run;", "the data set zzz is not known"),
        (SORTED + "data o; merge a b; by id; z = z * 2; run;", "carries the change on to the next rows"),
        ("proc transpose data=a out=o; by id; id g; var x; run;", "makes its columns from the data"),
        (
            "proc sql; create table o as select year(d) as d, count(*) as n from a group by d; quit;",
            "GROUP BY d is not clear",
        ),
    ],
)
def test_what_the_rules_cannot_do_stays_open(code, reason):
    converted = convert(A + code)
    [number] = converted.open
    assert reason in str(converted.pieces[number].problem)
    assert "raise NotImplementedError" in converted.code


def test_the_rest_of_a_program_is_converted_around_an_open_step():
    source = (PROGRAMS / "quarters_across.sas").read_text()
    source += "\ndata after; set quarters_across; best = max(of q1-q4); run;"
    converted = convert(source)
    assert [p.how for p in converted.pieces] == ["summary", "open", "columns"]
    assert list(converted.tables["after"]) == ["provider", "q1", "q2", "q3", "q4", "best"]


def test_functions_from_elsewhere_take_the_place_of_open_steps():
    path = PROGRAMS / "instalments.sas"
    source = path.read_text()
    converted = convert(source, read_given(path, source))
    assert not converted.open and "NotImplementedError" not in converted.code and "F.ceil" in converted.code


def test_the_published_code_is_what_the_converter_writes_today():
    for path in sorted(PROGRAMS.glob("*.sas")):
        source = path.read_text()
        published = PROGRAMS.parent / "converted" / f"{path.stem}.py"
        assert published.read_text() == convert(source, read_given(path, source)).code, (
            f"run `make page` ({path.name})"
        )
