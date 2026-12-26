"""The command line and the page, on a folder with three programs."""

import json
import re
import shutil

import pytest

from conftest import PROGRAMS
from sas2pyspark.cli import main


@pytest.fixture(scope="module")
def folder(tmp_path_factory):
    out = tmp_path_factory.mktemp("programs")
    for name in ("claim_sizes", "instalments"):
        shutil.copy(PROGRAMS / f"{name}.sas", out)
    (out / "by_hand").mkdir()
    shutil.copy(PROGRAMS / "by_hand" / "instalments.py", out / "by_hand")
    (out / "first_try").mkdir()
    shutil.copy(PROGRAMS / "first_try" / "claim_sizes.py", out / "first_try")
    (out / "open.sas").write_text(
        "/* input a: x 8 */ data o; set a; do while (x > 0); x = x - 1; end; run; data p; set a; run;"
    )
    return out


def test_convert_writes_a_module_and_says_what_to_watch_out_for(tmp_path, capsys):
    target = tmp_path / "sizes.py"
    assert main(["convert", str(PROGRAMS / "claim_sizes.sas"), "-o", str(target)]) == 0
    compile(target.read_text(), "sizes.py", "exec")
    said = capsys.readouterr().err
    assert "1 of 1 steps converted" in said and "'Medium' is cut to 'Mediu'" in said


def test_an_unknown_step_does_not_stop_the_rest(tmp_path, capsys):
    program = tmp_path / "mixed.sas"
    program.write_text("/* input a: x 8 */\nproc reg data=a; run;\ndata o; set a; run;")
    assert main(["convert", str(program)]) == 0
    said = capsys.readouterr()
    assert "open: line 2: PROC REG" in said.err and "def build_o(" in said.out


def test_a_program_that_cannot_be_read(tmp_path, capsys):
    bad = tmp_path / "bad.sas"
    bad.write_text("data o; x = 'open; run;")
    assert main(["convert", str(bad)]) == 2
    assert "line 1: cannot read" in capsys.readouterr().err


def test_the_page(folder, tmp_path, capsys):
    page = tmp_path / "page.html"
    assert (
        main(
            [
                "report",
                str(folder),
                "-o",
                str(page),
                "--trials",
                "6",
                "--jobs",
                "1",
                "--code",
                str(tmp_path / "py"),
            ]
        )
        == 0
    )
    said = capsys.readouterr().out
    assert "1 step left open" in said and (tmp_path / "py" / "open.py").exists()
    html = page.read_text()
    data = json.loads(re.search(r"const D = (.*?);\n", html).group(1).replace("<\\/", "</"))
    by_name = {p["name"]: p for p in data["programs"]}
    assert by_name["claim_sizes"]["holds"] and by_name["claim_sizes"]["other"]["difference"]["spark"]
    assert by_name["instalments"]["steps"] == ["given"] and by_name["open"]["open"] == 1
