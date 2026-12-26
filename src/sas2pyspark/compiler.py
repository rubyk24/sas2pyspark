"""From a whole SAS program to a Python module with one function per step."""

from __future__ import annotations

import ast
import shutil
import subprocess
from dataclasses import dataclass, field

from . import procs
from .datastep import StepWriter, Table, _variable, plan_step
from .errors import Unsupported
from .inputs import Input, inputs_of, is_date
from .layout import Columns
from .parser import parse
from .tree import DataStep, Means, Select, Skipped, Sort, Step, Transpose, Unread, ValueFormat
from .writer import quoted

TRIPLE = '"' * 3


@dataclass
class Piece:
    """One step of the original program and what became of it."""

    step: Step
    how: str  # nothing, columns, windows, fold, join, summary, sql, format, given or open
    writes: list[str]
    reads: list[str]
    code: str = ""
    notes: list[tuple[str, int]] = field(default_factory=list)
    problem: Unsupported | None = None


@dataclass
class Converted:
    code: str
    pieces: list[Piece]
    inputs: dict[str, Input]
    tables: dict[str, Columns]  # everything the program creates

    @property
    def open(self) -> list[int]:
        """Numbers of the steps that the rules cannot convert."""
        return [i for i, p in enumerate(self.pieces) if p.problem]


def reads_of(step: Step) -> list[str]:
    match step:
        case DataStep():
            return [d.name for d in step.inputs]
        case Sort() | Means() | Transpose():
            return [step.data.name]
        case Select():
            return [j.dataset.name for j in step.joins]
    return []


def writes_of(step: Step) -> list[str]:
    match step:
        case DataStep():
            return [d.name for d in step.outputs if d.name != "_null_"]
        case Sort() | Transpose():
            return [step.out.name]
        case Means():
            return [d.name for d, _ in step.outputs]
        case Select():
            return [step.table]
        case Unread():
            return step.writes
    return []


class Compiler:
    """`given` holds functions written by a person or by the agent, by the number of their step.
    With `only_done`, steps that are still open are left out, together with all that needs them."""

    def __init__(
        self, inputs: dict[str, Input], given: dict[int, str] | None = None, only_done: bool = False
    ):
        self.inputs, self.given, self.only_done = inputs, given or {}, only_done

    def compile(self, steps: list[Step]) -> Converted:
        # First as if every order mattered, to learn which steps depend on the order of their rows.
        # Then again, carrying the order only where it is needed.
        self.steps = steps
        uses = [u for _, u in self.convert([set(writes_of(s)) for s in steps])[0]]
        wanted: set[str] = set()
        needed: list[set[str]] = [set() for _ in steps]
        for i in range(len(steps) - 1, -1, -1):
            step, writes = steps[i], set(writes_of(steps[i]))
            needed[i] = wanted & writes
            wanted -= writes
            if uses[i] or (needed[i] and isinstance(step, Sort | DataStep)):
                wanted |= set(reads_of(step))
        pieces, tables = self.convert(needed)
        return self.assemble([p for p, _ in pieces], tables, wanted & set(self.inputs))

    def convert(self, ordered: list[set[str]]) -> tuple[list[tuple[Piece, bool]], dict[str, Table]]:
        tables = {
            n: Table(dict(i.columns), _variable(n), ["_seq"], [frozenset(i.key)] if i.key else [], n)
            for n, i in self.inputs.items()
        }
        self.formats: dict[str, ValueFormat] = {}
        self.calls: list[list[str]] = []  # what run() does for each step
        self.functions: set[str] = set()
        self.imports: set[str] = set()
        self.trusted: set[str] = set()  # inputs whose declared key a join relies on
        pieces: list[tuple[Piece, bool]] = []
        for i, step in enumerate(self.steps):
            piece = Piece(step, "nothing", writes_of(step), reads_of(step))
            self.calls.append([])
            uses = False
            try:
                for name in piece.reads:
                    if name not in tables:
                        text = f"the data set {name} is not known; describe it in a comment /* input {name}: ... */"
                        raise Unsupported(text, step.line)
                if i in self.given:
                    uses = self.from_outside(i, piece, tables, ordered[i])
                else:
                    uses = self.one(step, piece, tables, ordered[i])
            except Unsupported as e:
                piece.problem, piece.how = e if e.line else Unsupported(e.what, step.line), "open"
                for name in piece.writes:
                    tables.pop(name, None)
                if not self.only_done:
                    uses = self.leave_open(i, piece, tables, ordered[i])
            pieces.append((piece, uses))
        return pieces, tables

    def one(self, step: Step, piece: Piece, tables: dict[str, Table], ordered: set[str]) -> bool:
        """Converts one step. Returns whether its result depends on the order of its input."""
        match step:
            case DataStep():
                plan = plan_step(step, tables, self.formats)
                writer = StepWriter(plan, tables, self.formats, ordered)
                lines = writer.write()
                piece.how = (
                    "join" if plan.simple_merge and plan.mode == "columns" and not ordered else plan.mode
                )
                if plan.simple_merge:
                    sources = {tables[d.name].source for d in step.inputs} - {None}
                    self.trusted |= {n for n in sources if set(self.inputs[n].key) <= set(plan.by)}
                piece.notes = writer.found
                keys = writer.result_keys()
                for name, columns in plan.layout.outputs.items():
                    tables[name] = Table(columns, _variable(name), writer.result_order[name], keys[name])
                self.function(step, piece, lines)
                return plan.uses_order
            case Sort():
                before = tables[step.data.name]
                out, after = procs.sort(step, before, self.formats, step.out.name in ordered)
                after.variable = _variable(step.out.name)
                tables[step.out.name] = after
                if out is not None:
                    piece.how, piece.notes = "columns", out.found
                    self.function(step, piece, out.lines)
                    return step.nodupkey
                by = " ".join(n + (" (descending)" if down else "") for n, down in step.by)
                self.calls[-1].append(
                    f"# PROC SORT {step.data.name} by {by}: no work here, later steps apply the order."
                )
                if after.variable != before.variable:
                    self.calls[-1].append(f"{after.variable} = {before.variable}")
            case Means():
                out, made = procs.means(step, tables[step.data.name], self.formats)
                for name, table in made.items():
                    table.variable = _variable(name)
                    tables[name] = table
                piece.how, piece.notes = "summary", out.found
                self.function(step, piece, out.lines)
            case Select():
                out, table = procs.SelectWriter(step, tables, self.formats).write(step.table in ordered)
                table.variable = _variable(step.table)
                tables[step.table] = table
                piece.how, piece.notes = "sql", out.found
                self.function(step, piece, out.lines)
            case ValueFormat():
                piece.how, piece.code = "format", "\n".join(procs.value_format(step))
                self.formats[step.name] = step
            case Skipped(what, _):
                self.calls[-1].append(f"# {what} only prints, so there is nothing to convert.")
            case Transpose():
                raise Unsupported("PROC TRANSPOSE makes its columns from the data", step.line)
            case Unread():
                raise step.problem
        return False

    # ---- functions -------------------------------------------------------------------------
    def function(self, step: Step, piece: Piece, lines: list[str]) -> None:
        if not piece.writes:
            return
        title = " ".join(step.text.split(";")[0].split())
        title = title if len(title) < 80 else title[:76] + " ..."
        head = self.signature(piece, False)
        piece.code = "\n".join([head, f"    {TRIPLE}{title}; (line {step.line}){TRIPLE}", *lines])

    def signature(self, piece: Piece, number: bool) -> str:
        """The first line of a step's function. Also adds its call to run()."""
        made = [_variable(n) for n in piece.writes]
        reads = [_variable(n) for n in dict.fromkeys(piece.reads)]
        name = first = "build_" + "_and_".join(made[:2])
        n = 2
        while name in self.functions:
            name, n = f"{first}_{n}", n + 1
        self.functions.add(name)
        call = f"{name}({', '.join(reads)})"
        self.calls[-1].append(f"{', '.join(made)} = {f'sas.numbered({call})' if number else call}")
        result = "DataFrame" if len(made) == 1 else f"tuple[{', '.join(['DataFrame'] * len(made))}]"
        return f"def {name}({', '.join(f'{r}: DataFrame' for r in reads)}) -> {result}:"

    # ---- steps that the rules cannot convert -----------------------------------------------
    def observed(self, i: int) -> dict[str, Columns]:
        """The columns a step writes, found by running the original on test data. PROC TRANSPOSE, for
        example, makes its columns from the data."""
        from .data import Maker
        from .engine import Engine, SasError

        found: dict[str, Columns] = {}
        maker = Maker(self.steps, self.inputs)
        for seed in range(6):
            try:
                tables = Engine(maker.tables(seed, 80)).run(self.steps[: i + 1])
            except (SasError, Unsupported):
                continue
            for name in writes_of(self.steps[i]):
                found.setdefault(name, {}).update(tables[name].columns)
        return (
            found
            if isinstance(self.steps[i], DataStep)
            else {n: dict(sorted(c.items())) for n, c in found.items()}
        )

    def outside(self, i: int, piece: Piece, tables: dict[str, Table], ordered: set[str]) -> str:
        for name, columns in self.observed(i).items():
            tables[name] = Table(columns, _variable(name), ["_seq"] if name in ordered else [])
        return self.signature(piece, bool(ordered))

    def from_outside(self, i: int, piece: Piece, tables: dict[str, Table], ordered: set[str]) -> bool:
        """A function that a person or the agent wrote."""
        piece.how = "given"
        self.outside(i, piece, tables, ordered)
        lines, parts = self.given[i].splitlines(), []
        for node in ast.parse(self.given[i]).body:
            text = "\n".join(lines[node.lineno - 1 : node.end_lineno])
            if isinstance(node, ast.Import | ast.ImportFrom):
                self.imports.add(text)
            elif not (isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)):
                parts.append(text)
        piece.code = "\n\n\n".join(parts)
        return True

    def leave_open(self, i: int, piece: Piece, tables: dict[str, Table], ordered: set[str]) -> bool:
        """An empty function in the right place, for the agent or a person to fill in."""
        if not piece.writes:
            return False
        head = self.outside(i, piece, tables, ordered)
        text = piece.step.text.replace("\\", "\\\\").replace(TRIPLE, "'''")
        original = [f"    {row}".rstrip() for row in text.splitlines()]
        reason = quoted(f"not converted yet, {piece.problem}")
        title = f"    {TRIPLE}Not converted: {piece.problem}."
        piece.code = "\n".join(
            [head, title, "", *original, f"    {TRIPLE}", f"    raise NotImplementedError({reason})"]
        )
        return True

    # ---- the module ------------------------------------------------------------------------
    def assemble(self, pieces: list[Piece], tables: dict[str, Table], numbered: set[str]) -> Converted:
        written = dict.fromkeys(n for p in pieces for n in p.writes)
        created = [
            n for n in written if n in tables and tables[n].source != n
        ]  # not an input that was only sorted
        run = [
            "def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:",
            f"    {TRIPLE}The whole program. `tables` holds the data sets it starts from.{TRIPLE}",
        ]
        for name, given in self.inputs.items():
            columns = ", ".join(quoted(c) for c in given.columns)
            tail = ", numbered=True" if name in numbered else ""
            code = f"sas.prepare(tables[{quoted(name)}], [{columns}]{tail})"
            if given.key and name in self.trusted:
                code = f"sas.with_key({code}, [{', '.join(quoted(k) for k in given.key)}])"
            run.append(f"    {_variable(name)} = {code}")
        run += [f"    {c}" for calls in self.calls for c in calls]
        run.append("    return {")
        for name in created:
            table = tables[name]
            names = ", ".join(quoted(c) for c in table.columns)
            dates = [c for c, x in table.columns.items() if is_date(x.format)]
            tail = f", dates=[{', '.join(quoted(d) for d in dates)}]" if dates else ""
            run.append(f"        {quoted(name)}: sas.finish({table.variable}, [{names}]{tail}),")
        run.append("    }")
        body = "\n\n\n".join([*(p.code for p in pieces if p.code), "\n".join(run)])
        column = "Column, " if "Column)" in body else ""
        imports = {f"from pyspark.sql import {column}DataFrame", "from sas2pyspark import semantics as sas"}
        if "F." in body:
            imports.add("from pyspark.sql import functions as F")
        imports |= {i for i in self.imports if i != "from pyspark.sql import DataFrame"}
        head = [f"{TRIPLE}Converted from SAS by sas2pyspark.{TRIPLE}", "", *sorted(imports)]
        code = pretty("\n".join(head) + "\n\n\n" + body + "\n")
        return Converted(code, pieces, self.inputs, {n: tables[n].columns for n in created})


def pretty(code: str) -> str:
    """Sorts the imports and formats the code with ruff, if it is there."""
    tool = shutil.which("ruff")
    if tool is None:
        try:
            from ruff.__main__ import find_ruff_bin

            tool = find_ruff_bin()
        except (ImportError, FileNotFoundError):
            return code
    tasks = (
        ["check", "--isolated", "--select", "I,F401,UP034", "--fix", "--quiet", "-"],
        ["format", "--isolated", "--line-length", "110", "-"],
    )
    for task in tasks:
        done = subprocess.run([tool, *task], input=code, capture_output=True, text=True, check=False)
        if done.returncode:
            raise RuntimeError(f"the generated code is not valid Python:\n{done.stderr}\n{code}")
        code = done.stdout
    return code


def convert(source: str, given: dict[int, str] | None = None, only_done: bool = False) -> Converted:
    """SAS source text in, Python source text out."""
    return Compiler(inputs_of(source), given, only_done).compile(parse(source))
