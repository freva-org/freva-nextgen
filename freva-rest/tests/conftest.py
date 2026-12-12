"""Fixtures for the freva-rest tests.

The tests here only import freva_rest. Tests that need a running API get
the ``test_server`` fixture: the app in a uvicorn thread of this process,
started once per session on a free port, with the mock data loaded into
Solr. It is not autouse, so tests that don't ask for it never wait for it.
The services (Solr, MongoDB, Redis, Keycloak) come from
dev-env/docker-compose.yaml; see the justfile.

Further down: the fixtures for the STAC unit tests.
"""

import asyncio
import datetime
import importlib.util
import logging
import os
import socket
import sys
import threading
import time
import types
from contextlib import contextmanager
from getpass import getuser
from pathlib import Path
from typing import Any, Dict, Iterator, Sequence
from unittest import mock
from unittest.mock import AsyncMock

import pymongo
import pytest
import requests
import uvicorn
from py_oidc_auth_client import Token

from freva_rest.api import app
from freva_rest.config import ServerConfig
from freva_rest.databrowser_api.mock import read_data
from freva_rest.logger import reset_loggers

API_PREFIX = "/api/freva-nextgen"
SERVICE_TOKEN = "frv_test-service-token"
"""Read-only service token of the test deployment (its hash is in the
pytest environment, API_SERVICE_TOKENS). Every request needs a login, the
tests send this token unless they send an Authorization header of their
own; ``{"Authorization": None}`` sends none at all."""
SERVER_START_TIMEOUT = 60.0


def find_free_port() -> int:
    """Get a free port where we can start the test server."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("", 0))
        return int(s.getsockname()[1])


def load_data() -> None:
    """Populate the Solr cores with the mock data."""
    conf = ServerConfig(debug=True)
    for core in conf.solr_cores:
        asyncio.run(read_data(core, conf.solr_url))


def reset_solr() -> None:
    """Empty the Solr cores, then load the mock data.

    A session starts from the mock data and nothing else: no user data left
    by an aborted run, no documents loaded from another checkout path (the
    mock data's file paths, the Solr ids, are absolute).
    """
    conf = ServerConfig(debug=True)
    for core in conf.solr_cores:
        res = requests.post(
            f"{conf.solr_url}/solr/{core}/update?commit=true",
            json={"delete": {"query": "*:*"}},
            timeout=30,
        )
        res.raise_for_status()
    load_data()


def _run_server(port: int) -> None:
    """Serve the app on ``port``; runs in a daemon thread."""
    logging_config = uvicorn.config.LOGGING_CONFIG
    reset_loggers(logging.ERROR)
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        logging_config["loggers"][name]["level"] = "ERROR"
    with mock.patch(
        "freva_rest.databrowser_api.endpoints.DatabrowserSearch.batch_size", 3
    ):
        with mock.patch(
            "freva_rest.rest.server_config.proxy",
            f"http://localhost:{port}",
        ):
            reset_solr()
            uvicorn.run(
                app,
                host="0.0.0.0",
                port=port,
                reload=False,
                workers=None,
                log_level=logging.ERROR,
                log_config=logging_config,
            )


def wait_for_server(url: str, thread: threading.Thread) -> None:
    """Poll the health endpoint until the server answers.

    Replaces fixed sleeps: returns as soon as the server is up and fails
    early, with a clear message, if the server thread died.
    """
    deadline = time.monotonic() + SERVER_START_TIMEOUT
    while time.monotonic() < deadline:
        if not thread.is_alive():
            raise RuntimeError("The test server stopped while starting up.")
        try:
            if requests.get(f"{url}/ping", timeout=1).status_code == 200:
                return
        except requests.exceptions.RequestException:
            pass
        time.sleep(0.1)
    raise TimeoutError(f"The test server did not answer within {SERVER_START_TIMEOUT}s")


def start_server() -> str:
    """Start the API in a daemon thread and return its base URL once it is up."""
    port = find_free_port()
    thread = threading.Thread(target=_run_server, args=(port,), daemon=True)
    thread.start()
    url = f"http://localhost:{port}{API_PREFIX}"
    wait_for_server(url, thread)
    return url


@contextmanager
def default_auth(base_url: str) -> Iterator[None]:
    """Add the service token to requests to ``base_url`` that carry no
    Authorization header, the way a web server does for a public site."""
    original = requests.Session.request

    def request(
        self: requests.Session, method: str, url: str, *args: Any, **kwargs: Any
    ) -> requests.Response:
        headers = dict(kwargs.get("headers") or {})
        if str(url).startswith(base_url) and "Authorization" not in headers:
            headers["Authorization"] = f"Bearer {SERVICE_TOKEN}"
            kwargs["headers"] = headers
        return original(self, method, url, *args, **kwargs)

    with mock.patch.object(requests.Session, "request", request):
        yield


def server_env() -> Dict[str, str]:
    """The environment the server runs with: the REDIS_* aliases of API_REDIS_*."""
    env = os.environ.copy()
    for key in ("REDIS_HOST", "REDIS_USER", "REDIS_SSL_KEYFILE", "REDIS_SSL_CERTFILE"):
        env[key] = os.getenv(f"API_{key}", "")
    env["REDIS_PASS"] = os.getenv("API_REDIS_PASSWORD", "")
    return env


@pytest.fixture(scope="session")
def test_server() -> Iterator[str]:
    """A running freva-rest, for the whole session: yields its base URL."""
    user = getuser()
    with mock.patch.dict(os.environ, server_env(), clear=True):
        with mock.patch(
            "py_oidc_auth.broker.issuer.TokenBroker.get_user_info",
            new=AsyncMock(
                return_value={
                    "preferred_username": user,
                    "email": f"{user}@example.com",
                }
            ),
        ):
            url = start_server()
            with default_auth(url.removesuffix(API_PREFIX)):
                yield url


@pytest.fixture(scope="module")
def cfg() -> Iterator[ServerConfig]:
    """A valid server configuration, with the mock data in Solr."""
    conf = ServerConfig(debug=True)
    load_data()
    yield conf


@pytest.fixture(scope="function")
def flavour_server(test_server: str) -> Iterator[str]:
    """The test server with an empty flavours collection, restored afterwards."""
    server_config = ServerConfig()
    mongo_client = pymongo.MongoClient(server_config.mongo_url)
    col = mongo_client[server_config.mongo_db]["custom_flavours"]
    original_docs = list(col.find({}))
    try:
        col.delete_many({})
        yield test_server
    finally:
        col.delete_many({})
        if original_docs:
            col.insert_many(original_docs)


def mint_token(username: str, admin: bool = False, roles: Sequence[str] = ()) -> Token:
    """Mint a token with the server's own broker key, as the server would.

    With broker_mode the server only accepts its own RS256 JWTs, so tests
    get them straight from the token issuer instead of a round trip through
    Keycloak.
    """
    from freva_rest.auth import auth as oidc_auth

    broker = asyncio.run(oidc_auth._ensure_broker_ready())
    base = ["admin"] if admin else ["offline_access"]
    jwt, _ = broker.mint(
        sub=username,
        email=f"{username}@dkrz.de",
        roles=[*base, *roles],
        preferred_username=username,
    )
    now = int(datetime.datetime.now(datetime.timezone.utc).timestamp())
    return Token(
        access_token=jwt,
        token_type="Bearer",
        expires=now + 3600,
        refresh_token=jwt,
        refresh_expires=now + 7200,
        scope="openid profile email",
        headers={"Authorization": f"Bearer {jwt}"},
    )


@pytest.fixture(scope="function")
def auth(test_server: str) -> Dict[str, Token]:
    """A user token (janedoe), with an admin token (you) under "admin"."""
    return {**mint_token("janedoe"), "admin": mint_token(getuser(), admin=True)}


# --- STAC unit tests --------------------------------------------------------

# Directory that contains the ``freva_rest.stac_api`` package
_FREVA_REST_DIR = Path(__file__).resolve().parents[1] / "src" / "freva_rest"
_STAC_API_DIR = _FREVA_REST_DIR / "stac_api"
_UTILS_DIR = _FREVA_REST_DIR / "utils"


def _load_real(name: str, path: Path) -> types.ModuleType:
    """Import a dependency-free helper module straight from disk."""
    spec = importlib.util.spec_from_file_location(name, str(path))
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def stac_module() -> Iterator[object]:
    """
    Import ``stac_api.core`` in isolation with stubbed dependencies.
    """
    overridden = [
        "freva_rest.config",
        "freva_rest.logger",
        "freva_rest.utils",
        "freva_rest.utils.stac_utils",
        "freva_rest.utils.stac_assets",
        "freva_rest.utils.stats_utils",
        "sc",
        "sc.schema",
        "sc.core",
    ]
    saved = {name: sys.modules.get(name) for name in overridden}

    cfg = types.ModuleType("freva_rest.config")
    cfg.ServerConfig = type("ServerConfig", (), {})
    sys.modules["freva_rest.config"] = cfg

    lg = types.ModuleType("freva_rest.logger")
    lg.logger = logging.getLogger("stac-test")
    sys.modules["freva_rest.logger"] = lg

    utils_pkg = types.ModuleType("freva_rest.utils")
    utils_pkg.__path__ = [str(_UTILS_DIR)]
    sys.modules["freva_rest.utils"] = utils_pkg
    _load_real("freva_rest.utils.stac_utils", _UTILS_DIR / "stac_utils.py")
    _load_real("freva_rest.utils.stac_assets", _UTILS_DIR / "stac_assets.py")

    stats = types.ModuleType("freva_rest.utils.stats_utils")

    async def _store(**kwargs):
        return None

    stats.store_api_statistics = _store
    sys.modules["freva_rest.utils.stats_utils"] = stats

    pkg = types.ModuleType("sc")
    pkg.__path__ = [str(_STAC_API_DIR)]
    sys.modules["sc"] = pkg
    for mod in ["schema", "core"]:
        spec = importlib.util.spec_from_file_location(
            f"sc.{mod}", str(_STAC_API_DIR / f"{mod}.py")
        )
        module = importlib.util.module_from_spec(spec)
        sys.modules[f"sc.{mod}"] = module
        spec.loader.exec_module(module)
    try:
        yield sys.modules["sc.core"]
    finally:
        for name, original in saved.items():
            if original is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = original


@pytest.fixture()
def make_api(stac_module):
    """Factory building a STACAPI instance against a fake config."""

    class _Cfg:
        proxy = "https://host"
        solr_fields = ["project", "product", "model", "variable"]

    def _factory(**kwargs):
        return stac_module.STACAPI(_Cfg(), **kwargs)

    return _factory
