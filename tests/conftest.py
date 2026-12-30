import os

import pytest

os.environ["ENV"] = "local"  # must be set before importing common.config


@pytest.fixture(scope="session")
def spark():
    from common.spark import get_spark

    s = get_spark()
    yield s
    s.stop()
