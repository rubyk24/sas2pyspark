"""The engine and the compiler read the same tree, so a mistake here would go unnoticed by the proof.
These tests compare the tree with what the SAS documentation says about the text."""

import pytest

from sas2pyspark.errors import Unsupported
from sas2pyspark.parser import parse
from sas2pyspark.tree import (
    AddTo,
    Agg,
    Assign,
    Binary,
    Call,
    Delete,
    If,
    In,
    Item,
    KeepOnlyIf,
    Loop,
    Num,
    Output,
    Sort,
    Str,
    Unary,
    Unread,
    Var,
)  # fmt: skip

A, B, C, X = Var("a"), Var("b"), Var("c"), Var("x")


def expression(text: str):
    [step] = parse(f"data o; set i; x = {text}; run;")
    return step.body[0].value


def statement(text: str, before: str = ""):
    [step] = parse(f"data o; set i; {before} {text} run;")
    return step.body[0]


@pytest.mark.parametrize(
    ("text", "tree"),
    [
        ("a + b * c", Binary("+", A, Binary("*", B, C))),
        ("a - b - c", Binary("-", Binary("-", A, B), C)),
        ("-a ** 2", Unary("-", Binary("**", A, Num(2.0)))),
        ("a ** b ** c", Binary("**", A, Binary("**", B, C))),
        (
            "a = b or a = c and b = c",
            Binary("or", Binary("=", A, B), Binary("and", Binary("=", A, C), Binary("=", B, C))),
        ),
        ("a lt b lt c", Binary("and", Binary("<", A, B), Binary("<", B, C))),
        ("a ge 1", Binary(">=", A, Num(1.0))),
        ("a ~= .", Binary("^=", A, Num(None))),
        ("not a = b", Binary("=", Unary("not", A), B)),  # in a DATA step NOT binds first
        ("a || '-' || b", Binary("||", Binary("||", A, Str("-")), B)),
        ("a in (1, 3:5 .)", In(A, (Num(1.0), Num(3.0), Num(4.0), Num(5.0), Num(None)))),
        ("a not in ('x' 'y')", Unary("not", In(A, (Str("x"), Str("y"))))),
        ("'it''s'", Str("it's")),
        ("''", Str(" ")),
        ("'01JAN1960'd", Num(0.0)),
        ("'31dec1959'D", Num(-1.0)),
        (".5 + 1e2", Binary("+", Num(0.5), Num(100.0))),
        ("sum(of a1-a3)", Call("sum", (Var("a1"), Var("a2"), Var("a3")))),
        ("dif(a)", Binary("-", A, Call("lag", (A,)))),
    ],
)
def test_expressions(text, tree):
    assert expression(text) == tree


def test_not_covers_the_whole_comparison_in_sql():
    [step] = parse("proc sql; create table o as select a from i where not a = b; quit;")
    assert step.where == Unary("not", Binary("=", A, B))


def test_statements():
    assert statement("n + 1;") == AddTo("n", Num(1.0), 1)
    assert statement("if a;") == KeepOnlyIf(A, 1)
    assert statement("if a then delete;") == If(A, [Delete(1)], [], 1)
    assert statement("output o;") == Output(["o"], 1)
    assert statement("if a then x = 1; else if b then x = 2;").no[0].condition == B
    assert statement("do x = 1 to 9 by 2; output; end;") == Loop(
        "x", Num(1.0), Num(9.0), Num(2.0), [Output([], 1)], 1
    )
    assert statement("q{x + 1} = a;", "array q{3} a b c;") == Assign(
        Item("q", Binary("+", X, Num(1.0))), A, 1
    )


def test_declarations():
    [step] = parse(
        """data o(drop=z) p; merge a(in=ina keep=id x) b(rename=(x=y) where=(y > 0)); by id descending d;
        retain r 1 s t 'x'; length u $12 v 8; format d e date9. f; keep id x1-x3; array m{*} x1-x3; run;"""
    )
    assert [d.name for d in step.outputs] == ["o", "p"] and step.outputs[0].drop == ["z"]
    assert step.how == "merge" and step.inputs[0].flag == "ina" and step.inputs[0].keep == ["id", "x"]
    assert step.inputs[1].rename == {"x": "y"} and step.inputs[1].where == Binary(">", Var("y"), Num(0.0))
    assert step.by == [("id", False), ("d", True)]
    assert step.retain == {"r": Num(1.0), "s": Str("x"), "t": Str("x")}
    assert step.lengths == {"u": (True, 12), "v": (False, 8)}
    assert step.formats == {"d": "date9.", "e": "date9.", "f": ""}  # `date9` is no variable
    assert step.keep == ["id", "x1", "x2", "x3"] == ["id", *step.arrays["m"]]


def test_attributes_and_a_file():
    [step] = parse(
        """filename f "data\\claims.csv"; data o; infile f dsd dlm=',' firstobs=2;
        attrib id length=$8 label='x' day length=4 informat=yymmdd8. format=date9.; input id day c1-c2 $ p comma9.; run;"""
    )
    assert step.file == {"path": "data/claims.csv", "dsd": "yes", "dlm": ",", "firstobs": "2"}
    assert step.fields == [
        ("id", True, None), ("day", False, "yymmdd8."), ("c1", True, None), ("c2", True, None), ("p", False, "comma9."),
    ]  # fmt: skip


def test_procedures():
    sort, means, _, sql = parse(
        """proc sort data=a(where=(x > 0)) out=b nodupkey; by id descending x; run;
        proc means data=b nway noprint; class id; var x y; output out=c(drop=_type_) sum=sx sy n(y)=ny; run;
        proc print data=c; run;
        proc sql; create table d as select a.id, count(*) as n, sum(distinct x) as s from a left join b on a.id = b.id
        group by 1 having calculated n > 1 order by n desc; quit;"""
    )
    assert isinstance(sort, Sort) and sort.nodupkey and sort.by == [("id", False), ("x", True)]
    assert means.outputs[0][1] == [("sum", "x", "sx"), ("sum", "y", "sy"), ("n", "y", "ny")]
    assert sql.columns == [(Var("id", "a"), "id"), (Agg("count", None), "n"), (Agg("sum", X, True), "s")]
    assert sql.joins[1].how == "left" and sql.group == [Num(1.0)] and sql.order == [(Var("n"), True)]
    assert sql.having == Binary(">", Var("n", "calculated"), Num(1.0))


@pytest.mark.parametrize(
    ("code", "reason"),
    [
        ("data o;\nset a;\ncall symput('x', y);\nrun;", "line 3: the CALL statement"),
        ("proc reg data=a; run;", "line 1: PROC REG"),
        ("data o; set a; set b; run;", "more than one SET"),
        ("data o; x = 1; set a; run;", "statements before SET"),
        ("data o; set a point=n; run;", "point= on SET"),
        ("data o; set a; x = y =: 'a'; run;", "starts with"),
        ("data o; set a; do i = 1, 5; end; run;", "list of values"),
        ("proc sql; create table o as select a.x from a, b; quit;", "comma"),
    ],
)
def test_what_is_not_understood_is_reported_with_its_line(code, reason):
    [step] = parse(code)
    assert isinstance(step, Unread) and reason in str(step.problem)


def test_the_parser_goes_on_after_a_step_it_cannot_read():
    steps = parse(
        "data a b; set c; call symput('x', y); run; proc reg data=a; model y = x; quit; data d; set e; run;"
    )
    assert [type(s).__name__ for s in steps] == ["Unread", "Unread", "DataStep"]
    assert steps[0].writes == ["a", "b"] and "PROC REG" in str(steps[1].problem)


def test_text_that_never_ends_is_an_error():
    with pytest.raises(Unsupported, match="cannot read"):
        parse("data o; set a; x = 'open; run;")
