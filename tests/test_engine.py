"""The reference engine against results worked out by hand from the rules in the SAS documentation."""

import pytest

from sas2pyspark.engine import Engine, SasError, Table
from sas2pyspark.layout import Column
from sas2pyspark.parser import parse


def table(columns: str, *rows: tuple) -> Table:
    """table("id $2, x", ("a", 1), ...)"""
    parsed = {}
    for part in columns.split(","):
        name, *form = part.split()
        parsed[name] = Column(True, int(form[0][1:])) if form else Column(False)
    return Table(
        parsed,
        [{n: float(v) if isinstance(v, int) else v for n, v in zip(parsed, r, strict=True)} for r in rows],
    )


def run(code: str, **tables: Table) -> dict[str, list[tuple]]:
    done = Engine(tables).run(parse(code))
    return {n: [tuple(r.values()) for r in t.rows] for n, t in done.items()}


ONE = table("x", (1,))


def test_missing_is_smaller_than_everything():
    out = run(
        "data o; set a; small = x < -999; same = x = .; keep small same; run;", a=table("x", (None,), (5,))
    )
    assert out["o"] == [(1, 1), (0, 0)]


def test_the_first_value_sets_the_length_of_a_text():
    a = table("x", (1,), (2,))
    out = run("data o; set a; if x = 1 then k = 'no'; else k = 'maybe'; run;", a=a)
    assert out["o"] == [(1, "no"), (2, "ma")]


def test_joined_text_shows_the_blanks_of_a_variable():
    a = table("k $4", ("ab",))
    out = run("data o; set a; m = k || '!'; n = trim(k) || '!'; p = trim('') || '!'; keep m n p; run;", a=a)
    assert out["o"] == [("ab  !", "ab!", " !")]


def test_sum_statement_and_plain_addition():
    a = table("x", (1,), (None,), (3,))
    out = run("data o; set a; retain b 0; s + x; b = b + x; run;", a=a)
    assert out["o"] == [(1, 1, 1), (None, None, 1), (3, None, 4)]


def test_calculated_values_start_empty_on_every_row():
    out = run("data o; set a; if x = 1 then k = 9; run;", a=table("x", (1,), (2,)))
    assert out["o"] == [(1, 9), (2, None)]


def test_first_and_last_follow_the_outer_by_variable():
    a = table("g, h", (1, 7), (1, 8), (2, 8))
    out = run("data o; set a; by g h; f = first.h; l = last.g; keep f l; run;", a=a)
    assert out["o"] == [(1, 0), (1, 1), (1, 1)]  # h stays 8, but g changes


def test_unsorted_data_stops_a_by_step():
    with pytest.raises(SasError, match="not sorted"):
        run("data o; set a; by x; run;", a=table("x", (2,), (1,)))


def test_merge_walks_side_by_side():
    a, b = table("g, x", (1, 1), (1, 2), (1, 3)), table("g, y", (1, 10), (1, 20))
    assert run("data o; merge a b; by g; run;", a=a, b=b)["o"] == [(1, 1, 10), (1, 2, 20), (1, 3, 20)]


def test_merge_overwrites_only_where_there_is_something_to_read():
    a, b = table("g, x", (1, 1), (1, 2)), table("g, x", (1, 99))
    assert run("data o; merge a b; by g; run;", a=a, b=b)["o"] == [(1, 99), (1, 2)]


def test_a_changed_value_from_the_one_side_carries_on():
    a, b = table("g, x", (1, 1), (1, 2), (2, 3)), table("g, rate", (1, 10), (2, 10))
    out = run("data o; merge a b; by g; rate = rate * 2; run;", a=a, b=b)
    assert [r[2] for r in out["o"]] == [20, 40, 20]


def test_lag_remembers_the_last_time_it_ran():
    a = table("x", (1,), (2,), (3,), (4,))
    out = run("data o; set a; if mod(x, 2) = 0 then k = lag(x); p = lag(x); drop x; run;", a=a)
    assert out["o"] == [(None, None), (None, 1), (None, 2), (2, 3)]


def test_delete_ends_the_row_at_once():
    out = run("data o; set a; n + 1; if x = 2 then delete; m + 1; run;", a=table("x", (1,), (2,), (3,)))
    assert out["o"] == [(1, 1, 1), (3, 3, 2)]


def test_an_output_statement_replaces_the_one_at_the_end():
    out = run("data o; set a; output; x = 5; output; run; data p; set a; x = 5; run;", a=ONE)
    assert out["o"] == [(1,), (5,)] and out["p"] == [(5,)]


def test_the_counter_of_a_loop_ends_behind_the_last_value():
    assert run("data o; set a; do i = 1 to 3; end; do j = 5 to 1; end; run;", a=ONE)["o"] == [(1, 4, 5)]


def test_stacked_tables_and_columns_that_one_of_them_lacks():
    out = run("data o; set a b(in=q); from_b = q; run;", a=ONE, b=table("y", (7,)))
    assert out["o"] == [(1, None, 0), (None, 7, 1)]


def test_end_marks_the_last_row():
    assert run("data o; set a end=e; if e; run;", a=table("x", (1,), (2,)))["o"] == [(2,)]


def test_nodupkey_keeps_the_first_row_and_sorting_is_stable():
    a = table("g, x", (2, 1), (1, 9), (2, 0), (1, 3))
    out = run("proc sort data=a out=o; by g; run; proc sort data=a out=p nodupkey; by g; run;", a=a)
    assert out["o"] == [(1, 9), (1, 3), (2, 1), (2, 0)] and out["p"] == [(1, 9), (2, 1)]


def test_means_with_and_without_the_missing_class():
    a = table("k $1, x", ("a", 1), ("", 5), ("a", None))
    out = run("proc means data=a noprint; class k; var x; output out=o n=n sum=s; run;", a=a)
    assert out["o"] == [("", 0, 2, 1, 1), ("a", 1, 2, 1, 1)]  # the 5 is in no total at all
    out = run("proc means data=a noprint missing nway; class k; var x; output out=o sum=s; run;", a=a)
    assert out["o"] == [("", 1, 1, 5), ("a", 1, 2, 1)]


def test_transpose_names_its_columns_after_the_data():
    a = table("g, q $2, x", (1, "q1", 5), (1, "q2", 6), (2, "q2", 7))
    done = Engine({"a": a}).run(parse("proc transpose data=a out=o; by g; id q; var x; run;"))["o"]
    assert list(done.columns) == ["g", "_name_", "q1", "q2"]
    assert [tuple(r.values()) for r in done.rows] == [(1, "x", 5, 6), (2, "x", None, 7)]


def test_formats_and_their_open_borders():
    code = "proc format; value f 0 -< 5 = 'low' 5 - high = 'top' other = '?'; run; data o; set a; k = put(x, f.); run;"
    assert [r[1] for r in run(code, a=table("x", (0,), (4.9,), (5,), (None,), (-1,)))["o"]] == [
        "low",
        "low",
        "top",
        "?",
        "?",
    ]


def test_sql_puts_a_total_back_on_every_row():
    out = run("proc sql; create table o as select x, sum(x) as s from a; quit;", a=table("x", (1,), (2,)))
    assert out["o"] == [(1, 3), (2, 3)]


def test_sql_joins_empty_keys():
    a, b = table("k, x", (None, 1)), table("k, y", (None, 2))
    assert run("proc sql; create table o as select x, y from a inner join b on a.k = b.k; quit;", a=a, b=b)[
        "o"
    ] == [(1, 2)]


def test_a_while_loop():
    code = "data o; set a; n = 0; do while (x > 1); x = x / 2; n + 1; end; do until (n > 100); n = 101; end; run;"
    assert run(code, a=table("x", (8,), (1,)))["o"] == [(1, 101), (1, 101)]
