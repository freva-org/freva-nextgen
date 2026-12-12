"""Fixtures for the integration tests: the client and the data-loader
against a running freva-rest.

This suite is the one place where the packages meet, so it is the one that
needs the whole monorepo. It reuses the server start-up of the freva-rest
tests (freva-rest/tests/conftest.py) rather than keeping a second copy, and
adds the data-loader worker, which the zarr endpoints need.
"""

import importlib.util
import json
import os
import threading
from getpass import getuser
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from types import ModuleType
from typing import Dict, Iterator, List
from unittest import mock
from unittest.mock import AsyncMock

import pytest
from py_oidc_auth_client import Token
from typer.testing import CliRunner

from data_portal_worker.cli import _main as run_data_loader
from data_portal_worker.load_data import RedisCacheFactory as Cache
from freva_client.utils import logger

REPO = Path(__file__).resolve().parents[2]


def _load_rest_fixtures() -> ModuleType:
    """Import the freva-rest test helpers by path (they are no package)."""
    path = REPO / "freva-rest" / "tests" / "conftest.py"
    spec = importlib.util.spec_from_file_location("_freva_rest_test_helpers", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


rest = _load_rest_fixtures()


def redis_connection_kwargs() -> Dict[str, str]:
    """The redis connection settings from the API_REDIS_* variables."""
    return {
        "username": os.getenv("API_REDIS_USER", ""),
        "password": os.getenv("API_REDIS_PASSWORD", ""),
        "hostname": os.getenv("API_REDIS_HOST", ""),
        "ssl_certfile": os.getenv("API_REDIS_SSL_CERTFILE", ""),
        "ssl_keyfile": os.getenv("API_REDIS_SSL_KEYFILE", ""),
    }


def _run_loader() -> None:
    """Run the data-loader worker; runs in a daemon thread."""
    config = {
        "user": os.getenv("API_REDIS_USER", ""),
        "passwd": os.getenv("API_REDIS_PASSWORD", ""),
        "host": os.getenv("API_REDIS_HOST", ""),
        "ssl_cert": Path(os.getenv("API_REDIS_SSL_CERTFILE", "")).read_text(),
        "ssl_key": Path(os.getenv("API_REDIS_SSL_KEYFILE", "")).read_text(),
    }
    from base64 import b64encode

    with NamedTemporaryFile(suffix=".json") as temp_f:
        Path(temp_f.name).write_bytes(b64encode(json.dumps(config).encode("utf-8")))
        run_data_loader(Path(temp_f.name))


@pytest.fixture(scope="session", autouse=True)
def test_server() -> Iterator[str]:
    """freva-rest and the data-loader, for the whole session: yields the URL.

    The two talk through redis lists, so a request sent before the worker
    is up simply waits in the queue: no need to sleep until it is ready.
    """
    user = getuser()
    cache = Cache(**redis_connection_kwargs())
    cache.flushdb()
    with mock.patch.dict(os.environ, rest.server_env(), clear=True):
        with mock.patch(
            "py_oidc_auth.broker.issuer.TokenBroker.get_user_info",
            new=AsyncMock(
                return_value={
                    "preferred_username": user,
                    "email": f"{user}@example.com",
                }
            ),
        ):
            url = rest.start_server()
            threading.Thread(target=_run_loader, daemon=True).start()
            with rest.default_auth(url.removesuffix(rest.API_PREFIX)):
                yield url
    cache.flushdb()


@pytest.fixture(scope="session")
def redis_kw() -> Dict[str, str]:
    """The redis connection settings."""
    return redis_connection_kwargs()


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
def temp_dir() -> Iterator[Path]:
    """Run the test in a temporary working directory."""
    cwd = Path.cwd()
    with TemporaryDirectory() as temp_dir:
        os.chdir(temp_dir)
        yield Path(temp_dir)
    os.chdir(cwd)


@pytest.fixture(scope="function")
def cli_runner() -> Iterator[CliRunner]:
    """A CLI test runner; resets the CLI log handlers afterwards."""
    yield CliRunner()
    logger.reset_cli()


@pytest.fixture(scope="function")
def auth(test_server: str) -> Dict[str, Token]:
    """A user token (janedoe), with an admin token (you) under "admin"."""
    return {
        **rest.mint_token("janedoe"),
        "admin": rest.mint_token(getuser(), admin=True),
    }


@pytest.fixture(scope="function")
def token_file(auth: Token) -> Iterator[Path]:
    """The auth token, dumped into a temporary JSON file."""
    with NamedTemporaryFile(suffix=".json") as temp_f:
        out_f = Path(temp_f.name)
        out_f.write_text(json.dumps(auth))
        yield out_f


@pytest.fixture(scope="function")
def mock_authenticate(auth: Token) -> Iterator[Token]:
    """Make py_oidc_auth_client.authenticate return the test token.

    Patched at every import location, so the databrowser and the other
    modules get a valid token without a real OIDC flow.
    """
    with mock.patch("freva_client.query.authenticate", return_value=auth):
        with mock.patch("py_oidc_auth_client.authenticate", return_value=auth):
            yield auth


@pytest.fixture(scope="function", autouse=True)
def logged_in(request: pytest.FixtureRequest) -> Iterator[None]:
    """Every request needs a login: the client is logged in (as with
    mock_authenticate), unless the test asks for mock_authenticate_fail."""
    if "mock_authenticate_fail" in request.fixturenames:
        yield
        return
    token = rest.mint_token("janedoe")
    with mock.patch("freva_client.query.authenticate", return_value=token):
        with mock.patch("py_oidc_auth_client.authenticate", return_value=token):
            yield


@pytest.fixture(scope="function")
def mock_authenticate_fail() -> Iterator[None]:
    """Make py_oidc_auth_client.authenticate fail, as without a token."""
    error = RuntimeError("Authentication required")
    with mock.patch("freva_client.query.authenticate", side_effect=error):
        with mock.patch("py_oidc_auth_client.authenticate", side_effect=error):
            yield


_MOCK = "freva-rest/src/freva_rest/databrowser_api/mock/data/model"


@pytest.fixture(scope="function")
def user_data_payload_sample() -> Dict[str, List[str]]:
    """A user data payload that inserts successfully."""
    return {
        "user_metadata": [
            {
                "variable": "ua",
                "time_frequency": "mon",
                "time": "[1979-01-16T12:00:00Z TO 1979-11-16T00:00:00Z]",
                "cmor_table": "mon",
                "version": "",
                "file": (
                    f"{_MOCK}/global/cmip6/CMIP6/CMIP/MPI-M/MPI-ESM1-2-LR/amip"
                    "/r2i1p1f1/Amon/ua/gn/v20190815/"
                    "ua_mon_MPI-ESM1-2-LR_amip_r2i1p1f1_gn_197901-199812.nc"
                ),
            },
            {
                "variable": "ua",
                "time_frequency": "mon",
                "time": "[1979-01-16T12:00:00Z TO 1979-11-16T00:00:00Z]",
                "cmor_table": "mon",
                "version": "",
                "file": (
                    f"{_MOCK}/global/cmip6/CMIP6/CMIP/CSIRO-ARCCSS/ACCESS-CM2/"
                    "amip/r1i1p1f1/Amon/ua/gn/v20201108/"
                    "ua_Amon_ACCESS-CM2_amip_r1i1p1f1_gn_197901-201412.nc"
                ),
            },
            {
                "variable": "ua",
                "time_frequency": "mon",
                "time": "[1979-01-16T12:00:00Z TO 1979-11-16T00:00:00Z]",
                "cmor_table": "mon",
                "version": "",
                "file": (
                    f"{_MOCK}/global/cmip6/CMIP6/CMIP/CSIRO-ARCCSS/ACCESS-CM2/"
                    "amip/r1i1p1f1/Amon/ua/gn/v20191108/"
                    "ua_Amon_ACCESS-CM2_amip_r1i1p1f1_gn_197001-201512.nc"
                ),
            },
            {
                "variable": "pr",
                "time_frequency": "3h",
                "time": "[2007-01-02T01:30:00Z TO 2007-01-02T04:30:00Z]",
                "cmor_table": "3h",
                "version": "",
                "file": (
                    f"{_MOCK}/regional/cordex/output/EUR-11/GERICS/NCC-NorESM1-M/"
                    "rcp85/r1i1p1/GERICS-REMO2015/v1/3hr/pr/v20181212/"
                    "pr_EUR-11_NCC-NorESM1-M_rcp85_r1i1p1_GERICS-REMO2015"
                    "_v2_3hr_200701020130-200701020430.nc"
                ),
            },
            {
                "variable": "tas",
                "time_frequency": "day",
                "time": "[1949-12-01T12:00:00Z TO 1949-12-10T12:00:00Z]",
                "cmor_table": "day",
                "version": "",
                "file": (
                    f"{_MOCK}/regional/cordex/output/EUR-11/CLMcom/"
                    "MPI-M-MPI-ESM-LR/historical/r0i0p0/"
                    "CLMcom-CCLM4-8-17/v1/fx/orog/v20140515/"
                    "orog_EUR-11_MPI-M-MPI-ESM-LR_historical_r1i1p1_"
                    "CLMcom-CCLM4-8-17_v1_fx.nc"
                ),
            },
            {
                "variable": "tas",
                "time_frequency": "day",
                "time": "[1949-12-01T12:00:00Z TO 1949-12-10T12:00:00Z]",
                "cmor_table": "day",
                "version": "",
                "file": (
                    f"{_MOCK}/regional/cordex/output/EUR-11/CLMcom/"
                    "MPI-M-MPI-ESM-LR/historical/r1i1p1/"
                    "CLMcom-CCLM4-8-17/v1/daypt/tas/v20140515/"
                    "tas_EUR-11_MPI-M-MPI-ESM-LR_historical_r1i1p1_"
                    "CLMcom-CCLM4-8-17_v1_daypt_194912011200-194912101200.nc"
                ),
            },
        ],
        "facets": {"project": "cmip5", "experiment": "myFavExp"},
    }


@pytest.fixture(scope="function")
def user_data_payload_sample_partially_success() -> Dict[str, List[str]]:
    """A user data payload where one file entry is missing."""
    return {
        "user_metadata": [
            {
                "variable": "ua",
                "time_frequency": "mon",
                "time": "[1979-01-16T12:00:00Z TO 1979-11-16T00:00:00Z]",
                "cmor_table": "mon",
                "version": "",
                "file": (
                    f"{_MOCK}/global/cmip6/CMIP6/CMIP/MPI-M/MPI-ESM1-2-LR/amip/"
                    "r2i1p1f1/Amon/ua/gn/v20190815/"
                    "ua_mon_MPI-ESM1-2-LR_amip_r2i1p1f1_gn_197901-199812.nc"
                ),
            },
            {
                "variable": "ua",
                "time_frequency": "mon",
                "time": "[1979-01-16T12:00:00Z TO 1979-11-16T00:00:00Z]",
                "cmor_table": "mon",
                "version": "",
                "file": "",
            },
            {
                "variable": "tas",
                "time_frequency": "day",
                "time": "fx",
                "file": (
                    f"{_MOCK}/regional/cordex/output/EUR-11/CLMcom/"
                    "MPI-M-MPI-ESM-LR/historical/r0i0p0/"
                    "CLMcom-CCLM4-8-17/v1/fx/orog/v20140515/"
                    "orog_EUR-11_MPI-M-MPI-ESM-LR_historical_r1i1p1_"
                    "CLMcom-CCLM4-8-17_v1_fx.nc"
                ),
            },
        ],
        "facets": {"project": "cmip5", "experiment": "myFavExp"},
    }
