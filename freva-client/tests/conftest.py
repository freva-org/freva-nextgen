"""Fixtures for the freva-client tests.

These tests only import freva_client and need no services. The tests of the
client against a running freva-rest live in tests/integration.
"""

import os
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from typing import Dict, Iterator
from unittest import mock

import pytest
from typer.testing import CliRunner

from freva_client.utils import logger


def _prep_env(**config: str) -> Dict[str, str]:
    """A copy of the environment without any freva config, plus ``config``."""
    env = os.environ.copy()
    for key in ("FREVA_CONFIG", "EVALUATION_SYSTEM_CONFIG_FILE"):
        _ = env.pop(key, "")
    env.update(config)
    return env


@pytest.fixture(scope="function", autouse=True)
def user_cache_dir(tmp_path: Path) -> Iterator[str]:
    """Point the token file and the token cache at temporary places."""
    with NamedTemporaryFile(suffix=".json") as temp_f:
        with mock.patch.dict(os.environ, {"OIDC_TOKEN_FILE": temp_f.name}, clear=False):
            with mock.patch(
                "py_oidc_auth_client.token_store.user_cache_path",
                return_value=tmp_path,
            ):
                yield temp_f.name


@pytest.fixture(scope="function")
def cli_runner() -> Iterator[CliRunner]:
    """A CLI test runner; resets the CLI log handlers afterwards."""
    yield CliRunner()
    logger.reset_cli()


@pytest.fixture(scope="function")
def valid_freva_config() -> Iterator[Path]:
    """A valid freva configuration directory."""
    with mock.patch.dict(os.environ, _prep_env(), clear=True):
        with TemporaryDirectory() as temp_dir:
            freva_config = Path(temp_dir) / "share" / "freva" / "freva.toml"
            freva_config.parent.mkdir(exist_ok=True, parents=True)
            freva_config.write_text(
                "[freva]\nhost = 'https://www.freva.com:80/api'\ndefault_flavour = 'cmip6'\n"
            )
            yield Path(temp_dir)


@pytest.fixture(scope="function")
def invalid_freva_conf_file() -> Iterator[Path]:
    """A broken freva configuration file."""
    with TemporaryDirectory() as temp_dir:
        freva_config = Path(temp_dir) / "share" / "freva" / "freva.toml"
        freva_config.parent.mkdir(parents=True)
        with mock.patch.dict(
            os.environ,
            _prep_env(FREVA_CONFIG=str(freva_config)),
            clear=True,
        ):
            freva_config.write_text("[freva]\nhost = https://freva_conf/api")
            yield freva_config


@pytest.fixture(scope="function")
def valid_freva_config_commented_host() -> Iterator[Path]:
    """A valid freva config where the host key is commented out."""
    with mock.patch.dict(os.environ, _prep_env(), clear=True):
        with TemporaryDirectory() as temp_dir:
            freva_config = Path(temp_dir) / "share" / "freva" / "freva.toml"
            freva_config.parent.mkdir(exist_ok=True, parents=True)
            freva_config.write_text(
                "[freva]\n # host = 'https://www.freva.com:80/api'\ndefault_flavour = 'cmip6'\n"
            )
            yield freva_config


@pytest.fixture(scope="function")
def valid_eval_conf_file() -> Iterator[Path]:
    """A valid evaluation system configuration file."""
    with TemporaryDirectory() as temp_dir:
        eval_file = Path(temp_dir) / "eval.conf"
        eval_file.write_text(
            "[evaluation_system]\n"
            "solr.host = https://www.eval.conf:8081/api\n"
            "databrowser.port = 8080"
        )
        with mock.patch.dict(
            os.environ,
            _prep_env(EVALUATION_SYSTEM_CONFIG_FILE=str(eval_file)),
            clear=True,
        ):
            with mock.patch("sysconfig.get_path", lambda x, y="foo": str(temp_dir)):
                yield eval_file


@pytest.fixture(scope="function")
def invalid_eval_conf_file() -> Iterator[Path]:
    """An invalid evaluation system configuration file."""
    with TemporaryDirectory() as temp_dir:
        eval_file = Path(temp_dir) / "eval.conf"
        eval_file.write_text(
            "[foo]\nsolr.host = http://localhost\ndatabrowser.port = 8080"
        )
        with mock.patch.dict(
            os.environ,
            _prep_env(EVALUATION_SYSTEM_CONFIG_FILE=str(eval_file)),
            clear=True,
        ):
            with mock.patch("sysconfig.get_path", lambda x, y="foo": str(temp_dir)):
                yield eval_file
