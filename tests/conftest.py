import os

import pytest

from lakehouse.lake import build_spark

FORMAT = os.environ.get("LAKEHOUSE_FORMAT", "parquet")


@pytest.fixture(scope="session")
def spark():
    session = build_spark(FORMAT, app_name="lakehouse-tests")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def fmt():
    return FORMAT
