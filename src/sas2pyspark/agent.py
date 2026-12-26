"""What the rules cannot convert, Claude tries, and the prover decides.

The model never has the last word. Its function has to pass the same proof as every other step. If it
fails, the next request carries the smallest input that shows the mistake. After a few tries the step
is left to a person.

Every attempt is one request that contains everything: the step, the tables around it, and all earlier
attempts with what was wrong with them. So a run can be read, repeated and tested without a network.
"""

from __future__ import annotations

import ast
import inspect
import re
from collections.abc import Callable
from dataclasses import dataclass, field

from pyspark.sql import SparkSession

from . import semantics
from .compiler import Converted, convert
from .data import Maker
from .engine import Engine, SasError
from .errors import Unsupported
from .inputs import inputs_of
from .layout import Columns
from .parser import parse
from .prove import Prover, explain, sas_rows, shown

MODEL = "claude-opus-5-6"
ALLOWED_IMPORTS = {
    "pyspark.sql",
    "pyspark.sql.functions",
    "sas2pyspark",
    "sas2pyspark.semantics",
    "functools",
    "math",
}
FORBIDDEN_NAMES = {
    "eval", "exec", "compile", "open", "input", "print", "globals", "locals", "vars", "getattr", "setattr",
    "delattr", "breakpoint", "exit", "quit", "SparkSession",
}  # fmt: skip
FORBIDDEN_ATTRIBUTES = {
    "collect", "count_rows", "toPandas", "toLocalIterator", "foreach", "foreachPartition", "write", "writeTo",
    "writeStream", "read", "readStream", "sparkSession", "sparkContext", "rdd", "udf", "pandas_udf", "udtf",
    "java_method", "reflect", "try_reflect", "checkpoint", "createTempView", "createOrReplaceTempView", "expr",
    "call_function", "call_udf", "mapInPandas", "mapInArrow", "applyInPandas", "applyInArrow",
}  # fmt: skip

INSTRUCTIONS = """\
You convert one step of a SAS program into one PySpark function. The rest of the program is already
converted; your function has to fit into the gap.

How the tables look:
- Every SAS number is a double. A missing number is NULL.
- Every SAS text is a string without trailing blanks. Missing text is an empty string, never NULL.
- SAS dates are numbers: days since 1 January 1960.
- `_seq` holds the position of a row in the SAS data set. Spark delivers the rows in no order at all,
  so wherever the SAS result depends on the order, use `_seq`.
- Return exactly the columns that are asked for, with these names and types, and no others.

How SAS thinks:
- A missing number is smaller than every other number and equal to another missing number, so
  `x < 5` is true for a missing x. NULL in Spark does the opposite, which is the usual mistake.
- SUM(), MIN() and MAX() skip missing values; + - * / with a missing value give a missing value.

Rules for the code:
- Import only from pyspark.sql, sas2pyspark.semantics (as `sas`), functools and math.
- Stay in Spark: no UDFs, no pandas, no collect, no reading or writing of files, no SQL strings.
- A loop whose number of turns differs from row to row has no direct equivalent. Work out its result
  with arithmetic, or fold over a sequence with F.aggregate.

Your function is run against a reference implementation of SAS, on data made to find differences: empty
tables, missing values, ties, repeated keys, and values right at the limits the program uses. If the two
disagree, you get the smallest input that shows it. Find out why, then correct the function as a whole
and do not add an exception for that one input.

Answer with a single Python code block that holds the imports and the function.
"""


@dataclass
class Attempt:
    code: str
    problem: str


@dataclass
class Solved:
    converted: Converted
    given: dict[int, str] = field(default_factory=dict)
    attempts: dict[int, list[Attempt]] = field(default_factory=dict)  # what failed, by step
    left: list[int] = field(default_factory=list)  # steps that need a person


Ask = Callable[[str, str], str]  # (instructions, task) → answer


class Claude:
    """Sends one task to Claude and returns the text of the answer."""

    def __init__(self, model: str = MODEL, effort: str = "high", client=None):
        if client is None:
            import anthropic  # only this class needs the extra: pip install "sas2pyspark[agent]"

            client = anthropic.Anthropic()
        self.client, self.model, self.effort = client, model, effort
        self.tokens_in = self.tokens_out = 0

    def __call__(self, instructions: str, task: str) -> str:
        with self.client.beta.messages.stream(
            model=self.model,
            max_tokens=64_000,
            thinking={"type": "adaptive"},
            output_config={"effort": self.effort},
            system=[{"type": "text", "text": instructions, "cache_control": {"type": "ephemeral"}}],
            messages=[{"role": "user", "content": task}],
            betas=["server-side-fallback-2026-07-01"],
            fallbacks="default",
        ) as stream:
            answer = stream.get_final_message()
        self.tokens_in += answer.usage.input_tokens + (answer.usage.cache_read_input_tokens or 0)
        self.tokens_out += answer.usage.output_tokens
        if answer.stop_reason != "end_turn":
            raise RuntimeError(f"Claude stopped early: {answer.stop_reason}")
        return "".join(block.text for block in answer.content if block.type == "text")


# ---- the task ------------------------------------------------------------------------------
def helpers() -> str:
    """The functions of the semantics module, one line each, for the model to use."""
    lines = []
    for name, f in vars(semantics).items():
        if name.startswith("_") or not inspect.isfunction(f) or f.__module__ != semantics.__name__:
            continue
        text = " ".join((inspect.getdoc(f) or "").split(". ")[0].split())
        signature = str(inspect.signature(f)).replace("'", "")
        lines.append(f"- sas.{name}{signature}" + (f": {text.rstrip('.')}" if text else ""))
    return "\n".join(lines)


def described(columns: Columns) -> str:
    return ", ".join(
        f"{n} {f'string (at most {c.length})' if c.is_text else 'double'}" for n, c in columns.items()
    )


def example(source: str, number: int, converted: Converted) -> str:
    """A few rows that go into the step and what SAS makes of them."""
    steps, inputs = parse(source), inputs_of(source)
    piece = converted.pieces[number]
    for seed in range(40):
        try:
            engine = Engine(Maker(steps, inputs).tables(seed, 6))
            before = {n: engine.run(steps[:number])[n] for n in piece.reads}
            after = engine.run(steps[number : number + 1])
        except (SasError, Unsupported, KeyError):
            continue
        if not any(after[n].rows for n in piece.writes):
            continue
        parts = []
        for title, tables in (("In", before), ("Out", {n: after[n] for n in piece.writes})):
            for name, t in tables.items():
                plain = {n: type(c)(c.is_text, c.length) for n, c in t.columns.items()}
                parts.append(f"{title}, {name}:\n{shown(sas_rows(t, plain)[:8], list(plain))}")
        return "\n\n".join(parts)
    return "(no example)"


def task(source: str, number: int, converted: Converted, attempts: list[Attempt]) -> str:
    """Everything the model needs to know about one step."""
    piece = converted.pieces[number]
    signature = next(row for row in piece.code.splitlines() if row.startswith("def "))
    steps = parse(source)
    before = Engine(Maker(steps, inputs_of(source)).tables(0, 40)).run(steps[:number])
    parts = [
        f"The rules could not convert this step because of {piece.problem}.",
        f"```sas\n{piece.step.text}\n```",
        f"Write this function:\n```python\n{signature}\n```",
        "Tables that come in:\n"
        + "\n".join(f"- {n}: {described(before[n].columns)}, _seq bigint" for n in piece.reads),
        "Tables to return:\n" + "\n".join(f"- {n}: {described(converted.tables[n])}" for n in piece.writes),
        f"An example:\n```\n{example(source, number, converted)}\n```",
        f"Helpers you may use:\n{helpers()}",
    ]
    for i, a in enumerate(attempts, start=1):
        parts.append(f"Attempt {i} was wrong:\n```python\n{a.code}\n```\n{a.problem}")
    return "\n\n".join(parts)


# ---- the answer ----------------------------------------------------------------------------
def code_in(answer: str) -> str:
    blocks = re.findall(r"```(?:python|py)?[ \t]*\n(.*?)```", answer, re.S)
    return blocks[-1].strip() + "\n" if blocks else ""


def objection(code: str, name: str) -> str:
    """Why this code must not be run, or an empty text. It is written by a model and runs on this
    machine, so it is limited to building Spark expressions."""
    if not code:
        return "There was no Python code block in the answer."
    try:
        tree = ast.parse(code)
    except SyntaxError as e:
        return f"The code is not valid Python: line {e.lineno}: {e.msg}."
    functions = [n.name for n in tree.body if isinstance(n, ast.FunctionDef)]
    if name not in functions:
        return f"There is no function called {name}."
    for node in tree.body:
        fixed = isinstance(node, ast.Assign) or (
            isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)
        )
        if not (fixed or isinstance(node, ast.Import | ast.ImportFrom | ast.FunctionDef)):
            return "Only imports, constants and functions are allowed at the top level."
    for node in ast.walk(tree):
        match node:
            case ast.Import(names=names):
                modules = [n.name for n in names]
            case ast.ImportFrom(module=module, names=names):
                modules = [module or ""]
                if any(n.name in FORBIDDEN_NAMES | FORBIDDEN_ATTRIBUTES for n in names):
                    return f"Importing {', '.join(n.name for n in names)} is not allowed."
            case ast.Name(id=word) if word in FORBIDDEN_NAMES or word.startswith("__"):
                return f"Using {word} is not allowed."
            case ast.Attribute(attr=word) if word in FORBIDDEN_ATTRIBUTES or word.startswith("_"):
                return f"Using .{word} is not allowed."
            case _:
                continue
        if isinstance(node, ast.Import | ast.ImportFrom) and not set(modules) <= ALLOWED_IMPORTS:
            return f"Importing {', '.join(modules)} is not allowed."
    return ""


def solve(
    source: str, ask: Ask, spark: SparkSession, tries: int = 4, trials: int = 25, say=lambda text: None
) -> Solved:
    """Fills in the open steps of a program, one after the other."""
    done = Solved(convert(source))
    for number in done.converted.open:
        piece = done.converted.pieces[number]
        name = re.search(r"def (\w+)", piece.code).group(1)
        failed = done.attempts.setdefault(number, [])
        for attempt in range(1, tries + 1):
            say(f"{piece.writes[0]}: attempt {attempt}")
            code = code_in(ask(INSTRUCTIONS, task(source, number, done.converted, failed)))
            problem = objection(code, name)
            if not problem:
                problem = verdict(source, {**done.given, number: code}, spark, trials)
            if not problem:
                done.given[number] = code
                say(f"{piece.writes[0]}: accepted")
                break
            say(f"{piece.writes[0]}: rejected\n{problem}")
            failed.append(Attempt(code, problem))
        else:
            done.left.append(number)
        done.converted = convert(source, done.given)
    return done


def verdict(source: str, given: dict[int, str], spark: SparkSession, trials: int) -> str:
    """The smallest input for which this function is wrong, or an empty text."""
    converted = convert(source, given, only_done=True)
    try:
        proof = Prover(spark, parse(source), converted).prove(trials)
    except Exception as e:  # for example an error at import time
        return f"The code does not load: {type(e).__name__}: {e}"
    if proof.difference:
        return explain(proof.difference)
    return "" if proof.holds else "The function was never reached by the test data."
