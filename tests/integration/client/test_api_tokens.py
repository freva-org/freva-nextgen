"""API tokens from the client: create, use, list and revoke them."""

import json
from pathlib import Path
from typing import Iterator
from unittest import mock

import pymongo
import pytest
from typer.testing import CliRunner

from freva_client import api_tokens, databrowser
from freva_client.auth import authenticate
from freva_client.cli.cli_app import app


@pytest.fixture()
def store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """An empty token store, and no tokens on the server afterwards."""
    path = tmp_path / "tokens.json"
    monkeypatch.setenv(api_tokens.ENV_STORE, str(path))
    monkeypatch.delenv(api_tokens.ENV_TOKEN, raising=False)
    yield path
    from freva_rest.config import ServerConfig

    cfg = ServerConfig()
    with pymongo.MongoClient(cfg.mongo_url) as client:
        client[cfg.mongo_db]["api_tokens"].delete_many({})


def test_cli_round_trip(store: Path, test_server: str) -> None:
    runner = CliRunner()
    res = runner.invoke(
        app,
        ["auth", "token", "create", "jobs", "-s", "search", "--host", test_server],
    )
    assert res.exit_code == 0, res.output
    created = json.loads(res.stdout)
    assert created["token"].startswith("frvt_")
    stored = json.loads(store.read_text())
    assert [e["id"] for e in stored.values()] == [created["id"]]

    res = runner.invoke(app, ["auth", "token", "list", "--host", test_server])
    assert res.exit_code == 0, res.output
    assert [t["id"] for t in json.loads(res.stdout)] == [created["id"]]

    res = runner.invoke(
        app, ["auth", "token", "revoke", created["id"], "--host", test_server]
    )
    assert res.exit_code == 0 and "Revoked" in res.stdout
    assert json.loads(store.read_text()) == {}


def test_requests_use_the_stored_token(store: Path, test_server: str) -> None:
    """With a stored token, searches need no login at all."""
    api_tokens.create_token("search", host=test_server)
    refused = RuntimeError("no login here")
    with (
        mock.patch("freva_client.query.authenticate", side_effect=refused),
        mock.patch("py_oidc_auth_client.authenticate", side_effect=refused),
    ):
        search = databrowser(host=test_server)
        assert len(search) > 0
        assert search.auth_token is not None
        assert search.auth_token["access_token"].startswith("frvt_")
        assert authenticate(host=test_server)["access_token"].startswith("frvt_")


def test_errors_reach_the_user(store: Path, test_server: str) -> None:
    res = CliRunner().invoke(
        app,
        ["auth", "token", "create", "x", "--never-expires", "--host", test_server],
    )
    assert res.exit_code == 1
    with pytest.raises(ValueError, match="must expire"):
        api_tokens.create_token("x", expires_in_days=None, host=test_server)


def test_service_tokens_are_not_stored(store: Path, test_server: str) -> None:
    with pytest.raises(ValueError, match="Only admins"):
        api_tokens.create_token("site", service=True, host=test_server)
    assert api_tokens.list_tokens(host=test_server, all_users=False) == []
    with pytest.raises(ValueError, match="Only admins"):
        api_tokens.list_tokens(host=test_server, owner="someone")
    assert not store.exists()
