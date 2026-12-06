import pytest

from skypoints.config import load_config
from skypoints.db import bootstrap, connect


@pytest.fixture
def config():
    return load_config()


@pytest.fixture
def con(config):
    connection = connect(":memory:")
    bootstrap(connection, config)
    yield connection
    connection.close()
