from __future__ import annotations

from pathlib import Path

import pytest

from sas2pyspark.session import local_spark

PROGRAMS = Path(__file__).parent.parent / "programs"


@pytest.fixture(scope="session")
def spark():
    session = local_spark(3)
    yield session
    session.stop()
