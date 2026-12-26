"""The command line: convert, prove, agent and report."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from .compiler import Converted, convert
from .errors import Unsupported


def summary(c: Converted) -> str:
    """What the reader of a converted program should know, in a few lines."""
    out = []
    done = sum(p.problem is None for p in c.pieces)
    out.append(f"{done} of {len(c.pieces)} steps converted.")
    for i in c.open:
        out.append(f"  open: {c.pieces[i].problem}")
    notes = sorted({(line, text) for p in c.pieces for text, line in p.notes})
    if notes:
        out.append("Watch out:")
        out += [f"  line {line}: {text}" for line, text in notes]
    return "\n".join(out)


def _given(path: Path, source: str) -> dict[int, str]:
    from .report import read_given

    return read_given(path, source)


def run_convert(a) -> int:
    source = a.program.read_text(encoding="utf-8")
    converted = convert(source, _given(a.program, source))
    if a.output:
        a.output.write_text(converted.code, encoding="utf-8")
    else:
        print(converted.code)
    print(summary(converted), file=sys.stderr)
    return 0


def run_prove(a) -> int:
    from .prove import explain, prove, prove_other
    from .session import local_spark

    spark, wrong = local_spark(), 0
    for path in a.programs:
        source = path.read_text(encoding="utf-8")
        if a.code:
            from .report import tables_made

            code = a.code.read_text(encoding="utf-8")
            tables = a.table or tables_made(code)
            proof = prove_other(spark, source, code, tables, a.trials, a.seed)
        else:
            proof = prove(spark, source, a.trials, a.seed, _given(path, source))
        if proof.difference:
            wrong += 1
            print(f"{path.name}: DIFFERENT\n{explain(proof.difference)}\n")
        elif proof.holds:
            print(f"{path.name}: the same on {proof.trials} data sets, {proof.rows_compared:,} rows compared")
        else:
            wrong += 1
            print(f"{path.name}: nothing could be compared")
        for reason, times in proof.refused.items():
            print(f"  not compared on {times} data sets: {reason}")
    return 1 if wrong else 0


def run_agent(a) -> int:
    from .agent import Claude, solve
    from .session import local_spark

    source = a.program.read_text(encoding="utf-8")
    claude = Claude(a.model, a.effort)
    done = solve(source, claude, local_spark(), a.tries, a.trials, say=lambda t: print(t, file=sys.stderr))
    (a.output.write_text(done.converted.code, encoding="utf-8")) if a.output else print(done.converted.code)
    print(f"{claude.tokens_in:,} tokens read, {claude.tokens_out:,} written", file=sys.stderr)
    print(summary(done.converted), file=sys.stderr)
    return 1 if done.left else 0


def run_report(a) -> int:
    from .report import look_at_all, write_page

    programs = look_at_all(a.folder, a.trials, a.jobs)
    write_page(programs, a.output)
    if a.code:
        a.code.mkdir(parents=True, exist_ok=True)
        for p in programs:
            (a.code / f"{p.path.stem}.py").write_text(p.converted.code, encoding="utf-8")
    print(f"The page is in {a.output}")
    return 0 if all(p.proof.holds for p in programs) else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        "sas2pyspark", description="Converts SAS programs to PySpark and proves the result."
    )
    commands = parser.add_subparsers(required=True)

    c = commands.add_parser("convert", help="write the PySpark version of a program")
    c.add_argument("program", type=Path)
    c.add_argument("-o", "--output", type=Path)
    c.set_defaults(run=run_convert)

    c = commands.add_parser("prove", help="run both versions on difficult data and compare every row")
    c.add_argument("programs", type=Path, nargs="+")
    c.add_argument("--trials", type=int, default=25, help="how many data sets (default 25)")
    c.add_argument("--seed", type=int, default=1)
    c.add_argument(
        "--code",
        type=Path,
        help="test this PySpark file, with a function run(tables), instead of the conversion",
    )
    c.add_argument(
        "--table", action="append", help="with --code: a table to compare (default: what run() returns)"
    )
    c.set_defaults(run=run_prove)

    c = commands.add_parser("agent", help="let Claude write the steps that the rules leave open")
    c.add_argument("program", type=Path)
    c.add_argument("-o", "--output", type=Path)
    c.add_argument("--tries", type=int, default=4)
    c.add_argument("--trials", type=int, default=25)
    c.add_argument("--model", default="claude-opus-5-6")
    c.add_argument("--effort", default="high", choices=["low", "medium", "high", "xhigh", "max"])
    c.set_defaults(run=run_agent)

    c = commands.add_parser("report", help="convert and prove a folder of programs and write a page about it")
    c.add_argument("folder", type=Path)
    c.add_argument("-o", "--output", type=Path, default=Path("report.html"))
    c.add_argument("--code", type=Path, help="also write the converted programs into this folder")
    c.add_argument("--trials", type=int, default=25)
    c.add_argument("--jobs", type=int, default=2, help="programs at the same time, about 2 GB of memory each")
    c.set_defaults(run=run_report)

    a = parser.parse_args(argv)
    try:
        return a.run(a)
    except Unsupported as e:
        print(f"This program cannot be read: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
