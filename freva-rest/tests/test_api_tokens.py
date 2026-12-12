"""API tokens: creation rules, the store, the endpoints, and using them."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Dict, Iterator

import pymongo
import pytest
import requests

from freva_rest.api_tokens.rules import (
    Limits,
    TokenRequest,
    TokenRuleError,
    check_request,
    is_api_token,
    make_record,
    new_token,
    token_id,
)
from freva_rest.api_tokens.store import from_document, to_document
from freva_rest.auth import client_for_host
from freva_rest.config import ServerConfig
from freva_rest.context import set_registry
from freva_rest.projects import Defaults, build_registry
from freva_rest.projects.access import (
    ADMIN,
    SEARCH,
    USERDATA,
    ZARR,
    Principal,
    login_scopes,
)

from .conftest import mint_token

USER = Principal("jane", frozenset({"freva.x"}), scopes=login_scopes(False))
ADMIN_USER = Principal("boss", frozenset({"freva.admin"}), scopes=login_scopes(True))
LIMITS = Limits(max_days=90, admin_max_days=7)
NO_AUTH = {"Authorization": None}


def request(**kwargs: object) -> TokenRequest:
    values: Dict[str, object] = dict(
        name="ci", scopes=frozenset({SEARCH}), expires_in_days=30
    )
    values.update(kwargs)
    return TokenRequest(**values)  # type: ignore[arg-type]


class TestRules:
    def test_format(self) -> None:
        new_id, token = new_token()
        assert is_api_token(token) and token_id(token) == new_id
        assert token_id("frvt_short") is None
        assert token_id(token.replace(new_id, "XXXXXXXXXXXX")) is None
        assert not is_api_token("frv_service")

    @pytest.mark.parametrize(
        "creator,kwargs,message",
        [
            (USER, dict(name=" "), "1 to 64"),
            (USER, dict(scopes=frozenset({"root"})), "Unknown scopes: root"),
            (USER, dict(scopes=frozenset()), "at least one scope"),
            (USER, dict(scopes=frozenset({ADMIN})), "don't have: admin"),
            (USER, dict(kind="service"), "Only admins"),
            (ADMIN_USER, dict(kind="service", scopes=frozenset({ZARR})), "only search"),
            (USER, dict(expires_in_days=None), "must expire"),
            (
                ADMIN_USER,
                dict(expires_in_days=None, scopes=frozenset({ADMIN})),
                "admin scope must expire",
            ),
            (USER, dict(expires_in_days=0), "at least one day"),
            (USER, dict(expires_in_days=91), "at most 90 days"),
            (
                ADMIN_USER,
                dict(expires_in_days=8, scopes=frozenset({ADMIN})),
                "at most 7 days",
            ),
        ],
    )
    def test_refused(
        self, creator: Principal, kwargs: Dict[str, object], message: str
    ) -> None:
        with pytest.raises(TokenRuleError, match=message):
            check_request(request(**kwargs), creator, LIMITS)

    @pytest.mark.parametrize(
        "creator,kwargs",
        [
            (USER, {}),
            (USER, dict(scopes=frozenset({SEARCH, ZARR}), expires_in_days=90)),
            (ADMIN_USER, dict(expires_in_days=None)),
            (ADMIN_USER, dict(kind="service", expires_in_days=None)),
            (ADMIN_USER, dict(scopes=frozenset({ADMIN}), expires_in_days=7)),
        ],
    )
    def test_allowed(self, creator: Principal, kwargs: Dict[str, object]) -> None:
        check_request(request(**kwargs), creator, LIMITS)

    def test_record(self) -> None:
        now = datetime(2026, 1, 1, tzinfo=timezone.utc)
        record, token = make_record(request(), USER, "x", "k000001", now)
        assert record.matches(token) and not record.matches(token + "x")
        assert record.expires_at == now + timedelta(days=30)
        assert record.expired(now + timedelta(days=31))
        assert not record.expired(now)
        assert record.system_user == "k000001"
        principal = record.principal()
        assert principal.name == "jane" and principal.project == "x"
        assert principal.scopes == {SEARCH} and principal.roles == {"freva.x"}
        assert token not in repr(record) and record.hash not in repr(record)

    def test_service_record(self) -> None:
        record, _ = make_record(
            request(kind="service", expires_in_days=None, name="waterpark"),
            ADMIN_USER,
            "x",
            "k1",
        )
        assert record.expires_at is None and not record.expired(datetime.now())
        assert record.system_user == ""
        principal = record.principal()
        assert principal.service and principal.name == "service:waterpark"

    def test_document_round_trip(self) -> None:
        record, _ = make_record(request(), USER, "x", "k1")
        doc = to_document(record)
        assert from_document(doc) == record
        naive = {**doc, "created_at": doc["created_at"].replace(tzinfo=None)}
        assert from_document(naive).created_at == record.created_at


def auth(user: str, *roles: str) -> Dict[str, str]:
    token = mint_token(user, roles=roles)
    return {"Authorization": f"Bearer {token['access_token']}"}


@pytest.fixture()
def tokens(test_server: str) -> Iterator[str]:
    """The token endpoint, with an empty token collection afterwards."""
    yield f"{test_server}/auth/v2/tokens"
    cfg = ServerConfig()
    with pymongo.MongoClient(cfg.mongo_url) as client:
        client[cfg.mongo_db]["api_tokens"].delete_many({})


def create(url: str, headers: Dict[str, str], **body: object) -> requests.Response:
    payload: Dict[str, object] = dict(name="ci", scopes=[SEARCH], expires_in_days=7)
    payload.update(body)
    return requests.post(url, json=payload, headers=headers)


def bearer(token: str) -> Dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


class TestEndpoints:
    def test_create_and_use(self, tokens: str, test_server: str) -> None:
        res = create(tokens, auth("jane"))
        assert res.status_code == 201, res.text
        new = res.json()
        assert new["owner"] == "jane" and new["scopes"] == [SEARCH]
        search = f"{test_server}/databrowser/data-search/freva/file"
        assert requests.get(search, headers=bearer(new["token"])).status_code == 200
        res = requests.post(
            f"{test_server}/databrowser/userdata",
            json={"user_metadata": [], "facets": {}},
            headers=bearer(new["token"]),
        )
        assert res.status_code == 403
        assert "lacks the scope 'userdata'" in res.json()["detail"]

    def test_tokens_cannot_make_tokens(self, tokens: str) -> None:
        token = create(tokens, auth("jane")).json()["token"]
        for res in (
            create(tokens, bearer(token)),
            requests.get(tokens, headers=bearer(token)),
            requests.delete(f"{tokens}/abc", headers=bearer(token)),
        ):
            assert res.status_code == 403
            assert "needs a login" in res.json()["detail"]

    def test_rules_apply(self, tokens: str) -> None:
        res = create(tokens, auth("jane"), expires_in_days=None)
        assert res.status_code == 422 and "must expire" in res.json()["detail"]
        res = create(tokens, auth("jane"), scopes=[USERDATA], expires_in_days=10_000)
        assert res.status_code == 422

    def test_list_and_revoke(self, tokens: str, test_server: str) -> None:
        mine = create(tokens, auth("jane")).json()
        theirs = create(tokens, auth("joe")).json()
        listed = requests.get(tokens, headers=auth("jane")).json()
        assert [t["id"] for t in listed] == [mine["id"]]
        assert "token" not in listed[0]
        assert (
            requests.get(tokens, params={"all": True}, headers=auth("jane")).status_code
            == 403
        )
        res = requests.delete(f"{tokens}/{theirs['id']}", headers=auth("jane"))
        assert res.status_code == 404
        res = requests.delete(f"{tokens}/{mine['id']}", headers=auth("jane"))
        assert res.status_code == 204
        search = f"{test_server}/databrowser/data-search/freva/file"
        res = requests.get(search, headers=bearer(mine["token"]))
        assert res.status_code == 401

    def test_admin(self, tokens: str, test_server: str) -> None:
        boss = auth("boss", "freva.admin")
        joe = create(tokens, auth("joe")).json()
        everyone = requests.get(tokens, params={"all": True}, headers=boss).json()
        assert joe["id"] in [t["id"] for t in everyone]
        only_joe = requests.get(tokens, params={"owner": "joe"}, headers=boss).json()
        assert [t["owner"] for t in only_joe] == ["joe"]
        service = create(
            tokens, boss, name="waterpark", kind="service", expires_in_days=None
        )
        assert service.status_code == 201, service.text
        assert service.json()["expires_at"] is None
        site = bearer(service.json()["token"])
        search = f"{test_server}/databrowser/data-search/freva/file"
        assert requests.get(search, headers=site).status_code == 200
        res = requests.post(
            f"{test_server}/databrowser/flavours",
            json={"flavour_name": "x", "mapping": {"project": "p"}},
            headers=site,
        )
        assert res.status_code == 403 and "can only search" in res.json()["detail"]
        assert requests.delete(f"{tokens}/{joe['id']}", headers=boss).status_code == 204

    def test_invalid_tokens(self, tokens: str, test_server: str) -> None:
        search = f"{test_server}/databrowser/data-search/freva/file"
        new = create(tokens, auth("jane")).json()
        for bad in (
            "frvt_garbage",
            new["token"][:-2] + "xx",
            f"frvt_{'0' * 12}_{'a' * 43}",
        ):
            assert requests.get(search, headers=bearer(bad)).status_code == 401

    def test_expired_and_foreign_tokens(self, tokens: str, test_server: str) -> None:
        search = f"{test_server}/databrowser/data-search/freva/file"
        now = datetime.now(timezone.utc)
        expired, expired_token = make_record(request(), USER, "default", "")
        foreign, foreign_token = make_record(request(), USER, "other", "")
        cfg = ServerConfig()
        with pymongo.MongoClient(cfg.mongo_url) as client:
            collection = client[cfg.mongo_db]["api_tokens"]
            collection.insert_one(
                to_document(replace(expired, expires_at=now - timedelta(1)))
            )
            collection.insert_one(to_document(foreign))
        res = requests.get(search, headers=bearer(expired_token))
        assert res.status_code == 401 and "expired" in res.json()["detail"]
        res = requests.get(search, headers=bearer(foreign_token))
        assert res.status_code == 401 and "another project" in res.json()["detail"]

    def test_zarr_needs_the_scope(self, tokens: str, test_server: str) -> None:
        token = create(tokens, auth("jane")).json()["token"]
        res = requests.get(
            f"{test_server}/databrowser/extended-search/freva/file",
            params={"zarr_stream": True},
            headers=bearer(token),
        )
        assert res.status_code == 401
        res = requests.get(
            f"{test_server}/databrowser/load/freva", headers=bearer(token)
        )
        assert res.status_code == 403


class TestLoginClients:
    """Each project logs in with its own OIDC client."""

    @pytest.fixture()
    def projects(self) -> Iterator[None]:
        env = {
            "API_PROJECTS": "alpha,beta",
            "API_HOST_PATTERN": "{project}.test",
            "API_PROJECT_ALPHA_OIDC_CLIENT_ID": "freva-alpha",
            "API_PROJECT_ALPHA_OIDC_CLIENT_SECRET": "alpha-secret",
        }
        set_registry(build_registry(env, {}, Defaults()))
        try:
            yield
        finally:
            set_registry(None)

    def test_client_for_host(self, projects: None) -> None:
        alpha = client_for_host("ALPHA.test:443")
        assert alpha is not None
        assert alpha.client_id == "freva-alpha"
        assert alpha.client_secret == "alpha-secret"
        assert alpha.proxy == "https://alpha.test"
        assert client_for_host("beta.test") is None  # no client of its own
        assert client_for_host("evil.test") is None

    def test_single_project(self) -> None:
        assert client_for_host("anything") is None

    def test_login_redirect(self, projects: None, test_server: str) -> None:
        for host, client in (("alpha.test", "freva-alpha"), ("beta.test", "freva")):
            res = requests.get(
                f"{test_server}/auth/v2/login",
                params={"redirect_uri": "http://localhost/callback"},
                headers={"Host": host},
                allow_redirects=False,
            )
            assert res.status_code == 307, res.text
            assert f"client_id={client}&" in res.headers["location"]
