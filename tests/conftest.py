import os

import pytest

from ticket_insights.job import get_spark

FORMAT = os.environ.get("TABLE_FORMAT", "delta")


@pytest.fixture(scope="session")
def spark():
    session = get_spark(FORMAT)
    yield session
    session.stop()


@pytest.fixture(scope="session")
def table_format():
    return FORMAT
