"""Fixtures for the data-portal worker tests.

These tests only import data_portal_worker. A few of them talk to the TLS
redis from dev-env/docker-compose.yaml; the tests of the worker together
with freva-rest live in tests/integration.
"""

import json
import os
from base64 import b64encode
from pathlib import Path
from typing import Dict, Iterator

import pytest


def redis_connection_kwargs() -> Dict[str, str]:
    """The redis connection settings from the API_REDIS_* variables."""
    return {
        "username": os.getenv("API_REDIS_USER", ""),
        "password": os.getenv("API_REDIS_PASSWORD", ""),
        "hostname": os.getenv("API_REDIS_HOST", ""),
        "ssl_certfile": os.getenv("API_REDIS_SSL_CERTFILE", ""),
        "ssl_keyfile": os.getenv("API_REDIS_SSL_KEYFILE", ""),
    }


@pytest.fixture(scope="function", autouse=True)
def restore_environ() -> Iterator[None]:
    """Undo whatever a test does to os.environ.

    The loader's CLI writes its redis settings into os.environ, pointing at
    certs in a temporary directory that is gone after the test. Without this,
    every later test that reads API_REDIS_* would get those dead paths.
    """
    saved = os.environ.copy()
    yield
    os.environ.clear()
    os.environ.update(saved)


@pytest.fixture(scope="session")
def redis_kw() -> Dict[str, str]:
    """The redis connection settings."""
    return redis_connection_kwargs()


@pytest.fixture(scope="session")
def loader_config() -> Iterator[bytes]:
    """The base64 encoded loader configuration (redis user, host and certs)."""
    yield b64encode(
        json.dumps(
            {
                "user": os.getenv("API_REDIS_USER", ""),
                "passwd": os.getenv("API_REDIS_PASSWORD", ""),
                "host": os.getenv("API_REDIS_HOST", ""),
                "ssl_cert": Path(os.getenv("API_REDIS_SSL_CERTFILE", "")).read_text(),
                "ssl_key": Path(os.getenv("API_REDIS_SSL_KEYFILE", "")).read_text(),
            }
        ).encode("utf-8")
    )
