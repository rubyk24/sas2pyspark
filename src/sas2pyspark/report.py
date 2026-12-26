"""One page about a folder of SAS programs: what was converted, how, what to watch out for, and proof.

Next to a program `name.sas`, two folders may hold more: `by_hand/name.py` with functions for steps
that the rules leave open, and `first_try/name.py` with another conversion to put to the test.
"""

from __future__ import annotations

import ast
import json
import multiprocessing
import re
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from pathlib import Path

from .compiler import Converted, convert
from .errors import Unsupported
from .functions import to_date
from .inputs import is_date
from .prove import Difference, Proof, Rows, cell, in_order, prove, prove_other

HOW = {
    "columns": "Plain columns",
    "join": "Join",
    "windows": "Window functions",
    "fold": "Fold over ordered rows",
    "summary": "Group and total",
    "sql": "SQL",
    "format": "Label function",
    "given": "Written by hand, same proof",
    "open": "Still open",
    "nothing": "Nothing to do in Spark",
}


@dataclass
class Program:
    path: Path
    source: str
    given: dict[int, str]
    converted: Converted
    proof: Proof
    other: Proof | None = None  # of the first try
    other_code: str = ""


def read_given(path: Path, source: str) -> dict[int, str]:
    """The functions in by_hand/, matched to the open steps by the name of the table they build."""
    extra = path.parent / "by_hand" / f"{path.stem}.py"
    if not extra.exists():
        return {}
    code = extra.read_text(encoding="utf-8")
    names = {n.name for n in ast.parse(code).body if isinstance(n, ast.FunctionDef)}
    converted = convert(source)
    return {
        i: code
        for i in converted.open
        if any(f"build_{table.replace('.', '_')}" in names for table in converted.pieces[i].writes)
    }


def look_at(path: Path, trials: int) -> Program:
    """Everything about one program. Runs in a process of its own, with its own Spark."""
    from .session import local_spark

    spark = local_spark(3)
    source = path.read_text(encoding="utf-8")
    given = read_given(path, source)
    program = Program(path, source, given, convert(source, given), prove(spark, source, trials, given=given))
    other = path.parent / "first_try" / path.name.replace(".sas", ".py")
    if other.exists():
        program.other_code = other.read_text(encoding="utf-8")
        made = tables_made(program.other_code)
        program.other = prove_other(spark, source, program.other_code, made, trials)
    return program


def tables_made(code: str) -> list[str]:
    """The names in `return {"name": ...}`"""
    return re.findall(r'return \{\s*"([\w.]+)"', code)


def look_at_all(folder: Path, trials: int, jobs: int, say=print) -> list[Program]:
    paths = sorted(folder.glob("*.sas"))
    if not paths:
        raise Unsupported(f"{folder} has no .sas files")
    context = multiprocessing.get_context("spawn")
    out = []
    with ProcessPoolExecutor(jobs, mp_context=context) as pool:
        for program in pool.map(look_at, paths, [trials] * len(paths)):
            say(f"{program.path.name:<28}{verdict(program)}")
            out.append(program)
    return out


def verdict(p: Program) -> str:
    left = p.converted.open
    text = f"proven on {p.proof.trials} data sets, {p.proof.rows_compared:,} rows compared"
    if p.proof.difference:
        text = f"DIFFERS on {p.proof.difference.table or 'running it'}"
    elif not p.proof.holds:
        text = "nothing to compare"
    return text + (f"; {len(left)} step{'s' if len(left) > 1 else ''} left open" if left else "")


# ---- the page ------------------------------------------------------------------------------
def intro(source: str) -> tuple[str, str]:
    """The first comment: what the program does, and what to watch out for."""
    found = re.match(r"\s*/\*(.*?)\*/", source, re.S)
    text = " ".join(found.group(1).split()) if found and "input " not in found.group(1)[:8] else ""
    what, _, watch = text.partition(" Watch out: ")
    return what, watch[:1].upper() + watch[1:]


def rows_of(rows: Rows, marked: Rows = ()) -> list[dict]:
    left, out = list(marked), []
    for row in rows[:8]:
        differs = row in left
        if differs:
            left.remove(row)
        out.append({"cells": [cell(v).strip("'") if v != "" else "(empty)" for v in row], "differs": differs})
    return out


def difference(d: Difference) -> dict:
    inputs = []
    for name, t in d.inputs.items():
        rows = [
            tuple(to_date(r[n]) if is_date(c.format) else r[n] for n, c in t.columns.items()) for r in t.rows
        ]
        inputs.append({"name": name, "columns": list(t.columns), "rows": rows_of(rows)})
    return {
        "table": d.table,
        "columns": d.columns,
        "inputs": inputs,
        "sas": rows_of(in_order(d.expected), d.missing),
        "spark": rows_of(in_order(d.got), d.extra),
        "error": d.error,
    }


def page_data(programs: list[Program]) -> dict:
    out = []
    for p in programs:
        what, watch = intro(p.source)
        # The first comment is shown as text above the program.
        shown = re.sub(r"\A\s*/\*(?!\s*input ).*?\*/\s*", "", p.source, flags=re.S) if what else p.source
        pieces = p.converted.pieces
        why = ast.get_docstring(ast.parse(p.other_code)) if p.other_code else ""
        out.append(
            {
                "name": p.path.stem,
                "what": what or p.path.stem,
                "watch": watch,
                "sas": shown.strip(),
                "skipped": p.source.count("\n") - shown.count("\n"),
                "spark": p.converted.code.strip(),
                "steps": [x.how for x in pieces if x.how != "nothing"],
                "notes": sorted({(line, text) for x in pieces for text, line in x.notes}),
                "macros": "%macro" in p.source.lower(),
                "holds": p.proof.holds,
                "trials": p.proof.trials,
                "rows": p.proof.rows_compared,
                "open": len(p.converted.open),
                "difference": difference(p.proof.difference) if p.proof.difference else None,
                "other": {
                    "code": p.other_code[p.other_code.index('"""', 3) + 3 :].strip(),
                    "why": " ".join((why or "").partition("\n\n")[2].split()),
                    "difference": difference(p.other.difference),
                }
                if p.other and p.other.difference
                else None,
            }
        )
    return {"how": HOW, "programs": out}


def write_page(programs: list[Program], target: Path) -> None:
    template = (Path(__file__).parent / "report.html").read_text(encoding="utf-8")
    data = json.dumps(page_data(programs), ensure_ascii=False).replace("</", "<\\/")
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(template.replace("/*DATA*/null", data), encoding="utf-8")
