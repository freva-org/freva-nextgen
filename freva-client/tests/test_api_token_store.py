"""The client's API token store (no services needed)."""

import json
import stat
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator
from unittest import mock

import pytest
import requests

from freva_client import api_tokens, authenticate

API_URL = "https://freva.example.org/api/freva-nextgen"


@pytest.fixture(autouse=True)
def store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    path = tmp_path / "sub" / "tokens.json"
    monkeypatch.setenv(api_tokens.ENV_STORE, str(path))
    monkeypatch.delenv(api_tokens.ENV_TOKEN, raising=False)
    yield path


def put(token: str, expires_at: object = None) -> None:
    api_tokens._write(
        {API_URL: {"id": "abc", "token": token, "name": "x", "expires_at": expires_at}}
    )


def test_store_is_private(store: Path) -> None:
    put("frvt_one")
    assert stat.S_IMODE(store.stat().st_mode) == 0o600
    assert api_tokens.stored_token(API_URL) == "frvt_one"
    assert api_tokens.stored_token("https://other") is None


def test_environment_first(monkeypatch: pytest.MonkeyPatch) -> None:
    put("frvt_one")
    monkeypatch.setenv(api_tokens.ENV_TOKEN, "frvt_env")
    assert api_tokens.stored_token(API_URL) == "frvt_env"


def test_expired_tokens_are_skipped() -> None:
    past = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
    put("frvt_old", past)
    assert api_tokens.stored_token(API_URL) is None
    future = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()
    put("frvt_new", future)
    assert api_tokens.stored_token(API_URL) == "frvt_new"


def test_broken_store(store: Path) -> None:
    assert api_tokens.stored_token(API_URL) is None
    store.parent.mkdir(parents=True)
    store.write_text("not json")
    assert api_tokens.stored_token(API_URL) is None
    store.write_text("[]")
    assert api_tokens.stored_token(API_URL) is None


def test_forget() -> None:
    put("frvt_one")
    assert not api_tokens.forget_token(API_URL, "other-id")
    assert not api_tokens.forget_token("https://other")
    assert api_tokens.forget_token(API_URL, "abc")
    assert api_tokens.stored_token(API_URL) is None


def test_default_path(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(api_tokens.ENV_STORE)
    assert api_tokens.store_path().name == "api-tokens.json"


@mock.patch("freva_client.utils.requests.get")  # the server's login ports
def test_authenticate_prefers_the_api_token(_: mock.MagicMock) -> None:
    put("frvt_one")
    with mock.patch("py_oidc_auth_client.authenticate") as login:
        token = authenticate(host="https://freva.example.org")
    login.assert_not_called()
    assert token["headers"] == {"Authorization": "Bearer frvt_one"}
    with mock.patch("py_oidc_auth_client.authenticate") as login:
        with mock.patch("freva_client.auth.AuthConfig"):
            authenticate(host="https://freva.example.org", force=True)
    login.assert_called_once()


def test_errors_carry_the_detail() -> None:
    response = mock.MagicMock(spec=requests.Response, ok=False, status_code=422)
    response.json.return_value = {"detail": "Your tokens must expire."}
    with pytest.raises(ValueError, match="422: Your tokens must expire."):
        api_tokens._check(response)
    response.json.side_effect = ValueError
    response.text = "oops"
    with pytest.raises(ValueError, match="422: oops"):
        api_tokens._check(response)
    json.dumps(api_tokens.as_token("frvt_x"))


def test_private_store_only(store: Path) -> None:
    put("frvt_one")
    store.chmod(0o644)
    with mock.patch.object(api_tokens.logger, "warning") as warning:
        assert api_tokens.stored_token(API_URL) is None
        message = warning.call_args.args[0] % warning.call_args.args[1:]
        assert "others may read or change it" in message
        assert f"chmod 600 {store}" in message
        store.chmod(0o600)
        assert api_tokens.stored_token(API_URL) == "frvt_one"
        with mock.patch("os.getuid", return_value=store.stat().st_uid + 1):
            assert api_tokens.stored_token(API_URL) is None
        assert "belongs to another user" in warning.call_args.args[2]


def test_writing_makes_the_store_private_again(store: Path) -> None:
    put("frvt_one")
    store.chmod(0o666)
    # writers keep the other servers' tokens, then fix the mode
    assert api_tokens.forget_token("https://other") is False
    put("frvt_two")
    assert stat.S_IMODE(store.stat().st_mode) == 0o600
    assert api_tokens.stored_token(API_URL) == "frvt_two"
