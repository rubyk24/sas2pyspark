"""The macro language writes SAS code; these are texts in and texts out."""

import pytest

from sas2pyspark import macro
from sas2pyspark.errors import Unsupported


def tidy(text: str) -> str:
    return " ".join(macro.expand(text).split())


def test_variables_are_replaced_and_a_dot_ends_the_name():
    assert tidy("%let y = 2024; data claims_&y.x; set a&y; run;") == "data claims_2024x; set a2024; run;"


def test_two_ampersands_look_up_a_name_that_is_built_first():
    assert tidy("%let n=2; %let file2=b.csv; x = &&file&n;") == "x = b.csv;"


def test_single_quotes_protect_the_text_and_double_quotes_do_not():
    assert tidy("%let y = 1; a = '&y'; b = \"&y\";") == "a = '&y'; b = \"1\";"


def test_a_loop_repeats_its_text():
    code = "%macro m(last); %do i = 1 %to &last; x&i = &i; %end; %mend; %m(3)"
    assert tidy(code) == "x1 = 1; x2 = 2; x3 = 3;"


def test_a_condition_keeps_one_side():
    code = "%macro m(a=1); %if &a = 1 %then %do; yes; %end; %else %do; no; %end; %mend; %m() %m(a=2)"
    assert tidy(code) == "yes; no;"


def test_comments_vanish_but_line_numbers_stay():
    expanded = macro.expand("/* one\n two */\n* three;\nx = 1;")
    assert expanded.split("\n")[3].strip() == "x = 1;"


def test_calculations():
    assert tidy("%let a = %eval(2 + 3 * 2); x = &a; y = %upcase(abc);") == "x = 8; y = ABC;"


def test_an_unknown_macro_is_an_error():
    with pytest.raises(Unsupported):
        macro.expand("%nothing_like_this(1)")
