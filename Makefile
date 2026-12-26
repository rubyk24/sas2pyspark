.PHONY: setup test page cms

setup:            ## install everything, including what the agent needs
	uv sync --extra agent

test:             ## all tests, about four minutes
	uv run ruff check . && uv run ruff format --check .
	uv run pytest

page:             ## prove every program on 200 data sets and write docs/index.html and converted/
	uv run sas2pyspark report programs -o docs/index.html --code converted --trials 200 --jobs 3

cms:              ## convert two real programs of the US government and compare them on the public files
	uv run python scripts/cms.py
