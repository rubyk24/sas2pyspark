"""The loop around the model, with answers written here instead of by a model. The prover is real."""

import json

import pytest

from conftest import PROGRAMS
from sas2pyspark.agent import INSTRUCTIONS, Claude, code_in, objection, solve

SOURCE = (PROGRAMS / "instalments.sas").read_text()
RIGHT = (PROGRAMS / "by_hand" / "instalments.py").read_text()
DIVIDED = 'F.ceil(sas.divide(F.col("amount"), F.col("monthly")))'
WRONG = RIGHT.replace(
    DIVIDED, '(F.floor(sas.divide(F.col("amount"), F.col("monthly"))) + 1)'
)  # wrong if it divides evenly


def answer(code: str) -> str:
    return f"This should do it.\n\n```python\n{code}```\n"


def test_a_wrong_answer_comes_back_with_the_input_that_shows_it(spark):
    assert WRONG != RIGHT
    answers, tasks = iter([answer(WRONG), answer(RIGHT)]), []

    def ask(instructions: str, task: str) -> str:
        assert instructions == INSTRUCTIONS
        tasks.append(task)
        return next(answers)

    done = solve(SOURCE, ask, spark)
    assert not done.left and not done.converted.open
    assert "DO WHILE" in tasks[0] and "def build_instalments(debts: DataFrame) -> DataFrame:" in tasks[0]
    assert "Attempt 1 was wrong" in tasks[1] and "the two programs disagree on instalments" in tasks[1]
    assert "F.floor" in tasks[1]  # the model sees its own mistake


def test_the_step_stays_open_if_no_answer_is_right(spark):
    done = solve(SOURCE, lambda i, t: answer(WRONG), spark, tries=2)
    assert done.left == [0] and "NotImplementedError" in done.converted.code


@pytest.mark.parametrize(
    ("line", "reason"),
    [
        ("import os", "Importing os"),
        ("from subprocess import run", "Importing subprocess"),
        ("    open('x')", "Using open"),
        ("    debts.sparkSession.sql('x')", "Using .sparkSession"),
        ("    debts.write.parquet('x')", "Using .write"),
        ("    ().__class__", "Using .__class__"),
        ("    F.expr('java_method(1)')", "Using .expr"),
        ("    F.udf(len)", "Using .udf"),
        ("    getattr(F, 'udf')", "Using getattr"),
        ("print(1)", "Only imports"),
    ],
)
def test_code_that_could_do_more_than_build_a_table_is_never_run(line, reason):
    code = f"{RIGHT}{line}\n"
    assert reason in objection(code, "build_instalments")


def test_objections_to_an_answer_without_code():
    assert objection(code_in("I am not sure."), "f") == "There was no Python code block in the answer."
    assert "no function called" in objection("x = 1", "f")
    assert "not valid Python" in objection("def f(:", "f")
    assert objection(RIGHT, "build_instalments") == ""


def test_the_request_to_claude():
    """The real SDK, with a pretended server: what is sent, and how the answer is read."""
    anthropic = pytest.importorskip("anthropic")
    httpx2 = pytest.importorskip("httpx2")
    sent = []
    events = [
        ("message_start", {"message": {"id": "msg_1", "type": "message", "role": "assistant", "model": "claude-opus-5-6",
                                       "content": [], "stop_reason": None, "stop_sequence": None,
                                       "usage": {"input_tokens": 1200, "output_tokens": 1}}}),
        ("content_block_start", {"index": 0, "content_block": {"type": "text", "text": ""}}),
        ("content_block_delta", {"index": 0, "delta": {"type": "text_delta", "text": "```python\nx"}}),
        ("content_block_delta", {"index": 0, "delta": {"type": "text_delta", "text": " = 1\n```"}}),
        ("content_block_stop", {"index": 0}),
        ("message_delta", {"delta": {"stop_reason": "end_turn", "stop_sequence": None}, "usage": {"output_tokens": 40}}),
        ("message_stop", {}),
    ]  # fmt: skip

    def server(request):
        sent.append(json.loads(request.content))
        body = "".join(
            f"event: {name}\ndata: {json.dumps({'type': name, **data})}\n\n" for name, data in events
        )
        return httpx2.Response(200, headers={"content-type": "text/event-stream"}, text=body)

    http = anthropic.DefaultHttpxClient(transport=httpx2.MockTransport(server))
    claude = Claude(client=anthropic.Anthropic(api_key="not-a-key", http_client=http))
    assert code_in(claude("the instructions", "the task")) == "x = 1\n"
    [request] = sent
    assert request["model"] == "claude-opus-5-6" and request["fallbacks"] == "default" and request["stream"]
    assert request["system"][0]["text"] == "the instructions"
    assert request["messages"] == [{"role": "user", "content": "the task"}]
    assert (claude.tokens_in, claude.tokens_out) == (1200, 40)

    events[-2][1]["delta"]["stop_reason"] = "refusal"
    with pytest.raises(RuntimeError, match="refusal"):
        claude("the instructions", "the task")
