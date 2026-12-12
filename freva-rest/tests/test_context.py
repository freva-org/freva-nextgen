"""Projects per request: Host header -> project, login, roles, service tokens.

The running test server is switched to a registry with two projects,
``alpha`` and ``beta``, each with its own data in the memory backend.
"""

import json
import time
from pathlib import Path
from typing import Dict, Iterator, List
from unittest import mock

import pymongo
import pytest
import requests

from freva_rest.config import ServerConfig
from freva_rest.context import Access, context_for, projects, set_registry
from freva_rest.databrowser_api.core import DatabrowserSearch
from freva_rest.projects import Defaults, Registry, build_registry
from freva_rest.projects.access import Principal, hash_token
from freva_rest.search.memory import MemoryBackend
from freva_rest.tokens import main as token_cli

from .conftest import SERVICE_TOKEN, mint_token

MOCK_DIR = Path(__file__).parents[1] / "src" / "freva_rest" / "databrowser_api" / "mock"
ALPHA_TOKEN = "frv_alpha-website"
MEMORY_URL = "memory://context-tests"
NO_AUTH = {"Authorization": None}


def mock_docs(core: str) -> List[Dict[str, object]]:
    text = (MOCK_DIR / f"{core}.json").read_text()
    docs: List[Dict[str, object]] = json.loads(text.replace("$CWD", str(MOCK_DIR)))
    return docs


def two_projects() -> Registry:
    env = {
        "API_PROJECTS": "alpha,beta",
        "API_HOST_PATTERN": "{project}.test",
        "API_SEARCH_BACKEND": "memory",
        "API_SEARCH_URL": MEMORY_URL,
        "API_PROJECT_ALPHA_SERVICE_TOKENS": hash_token(ALPHA_TOKEN),
    }
    return build_registry(
        env, {}, Defaults(services=("databrowser", "stacapi", "zarr-stream"))
    )


@pytest.fixture(scope="class")
def multi(test_server: str) -> Iterator[str]:
    """The test server, serving the projects alpha and beta."""
    registry = two_projects()
    backends = []
    for project, wanted in (("alpha", "observations"), ("beta", "cmip6")):
        backend = MemoryBackend(MEMORY_URL, registry.get(project).names.collections)
        backend.clear()
        for core, versions in (("latest", False), ("files", True)):
            docs = [
                d
                for d in mock_docs(core)
                if wanted in [str(p).lower() for p in d["project"]]  # type: ignore
            ]
            backend.load(docs, versions=versions)
        backends.append(backend)
    set_registry(registry)
    try:
        yield test_server
    finally:
        set_registry(None)
        for backend in backends:
            backend.clear()


def user(name: str, *roles: str) -> Dict[str, str]:
    return {"Authorization": f"Bearer {mint_token(name, roles=roles)['access_token']}"}


def on(host: str, headers: Dict[str, str]) -> Dict[str, str]:
    return {**headers, "Host": host}


class TestProjects:
    """Each project sees its own data."""

    def search(self, url: str, headers: Dict[str, str]) -> requests.Response:
        return requests.get(
            f"{url}/databrowser/data-search/freva/file", headers=headers
        )

    def test_own_data_only(self, multi: str) -> None:
        member = user("jane", "freva.alpha", "freva.beta")
        alpha = self.search(multi, on("alpha.test", member))
        beta = self.search(multi, on("beta.test", member))
        assert alpha.status_code == beta.status_code == 200
        alpha_files, beta_files = set(alpha.text.split()), set(beta.text.split())
        assert alpha_files == {
            str(d["file"])
            for d in mock_docs("latest")
            if "observations" in [str(p).lower() for p in d["project"]]  # type: ignore
        }
        assert beta_files and not alpha_files & beta_files

    def test_unknown_host(self, multi: str) -> None:
        res = self.search(multi, on("evil.test", user("jane", "freva.alpha")))
        assert res.status_code == 400

    def test_no_login(self, multi: str) -> None:
        res = self.search(multi, on("alpha.test", NO_AUTH))  # type: ignore
        assert res.status_code == 401
        assert res.headers["www-authenticate"] == "Bearer"

    def test_not_a_member(self, multi: str) -> None:
        res = self.search(multi, on("beta.test", user("jane", "freva.alpha")))
        assert res.status_code == 403

    def test_admin_may_use_every_project(self, multi: str) -> None:
        res = self.search(multi, on("beta.test", user("boss", "freva.admin")))
        assert res.status_code == 200

    def test_statistics_per_project(self, multi: str) -> None:
        cfg = ServerConfig()
        with pymongo.MongoClient(cfg.mongo_url) as client:
            stats = client["freva_alpha"]["search_queries"]
            stats.drop()
            self.search(multi, on("alpha.test", user("jane", "freva.alpha")))
            # the statistics are written in the background
            for _ in range(50):
                if stats.count_documents({}):
                    break
                time.sleep(0.1)
            assert stats.count_documents({}) == 1

    def test_links_use_the_project_url(self, multi: str) -> None:
        res = requests.get(
            f"{multi}/stacapi/", headers=on("alpha.test", user("jane", "freva.alpha"))
        )
        assert res.status_code == 200
        hrefs = [link["href"] for link in res.json()["links"]]
        assert any(h.startswith("https://alpha.test/") for h in hrefs)

    def test_facet_fields_from_the_backend(self, multi: str) -> None:
        res = requests.get(
            f"{multi}/databrowser/metadata-search/freva/file",
            headers=on("beta.test", user("jane", "freva.beta")),
        )
        assert res.status_code == 200
        assert res.json()["facets"]["project"] == ["cmip6", 4]

    @pytest.mark.asyncio
    async def test_cache_refresh_per_project(self, multi: str) -> None:
        contexts = projects()
        assert [c.project.id for c in contexts] == ["alpha", "beta"]
        for ctx in contexts:
            await DatabrowserSearch.refresh_extended_search_cache(ctx)

    def test_write_needs_membership(self, multi: str) -> None:
        res = requests.post(
            f"{multi}/databrowser/flavours",
            json={"flavour_name": "x", "mapping": {"project": "p"}},
            headers=on("beta.test", user("jane", "freva.alpha")),
        )
        assert res.status_code == 403


class TestContextUnits:
    """Parts of the context that need no request."""

    def test_project_mongo_user(self) -> None:
        env = {
            "API_PROJECTS": "alpha",
            "API_HOST_PATTERN": "{project}.test",
            "API_PROJECT_ALPHA_MONGO_USER": "freva_alpha",
            "API_PROJECT_ALPHA_MONGO_PASSWORD": "pw",
        }
        project = build_registry(env, {}, Defaults()).get("alpha")
        ctx = context_for(project)
        # the client connects lazily: nothing is contacted here
        assert ctx.mongo_db.name == "freva_alpha"
        assert ctx.mongo_db.client is context_for(project).mongo_db.client
        assert "freva_alpha:pw@" in ctx.config.mongo_url_for("freva_alpha", "pw")
        assert ctx.mongo_collection_userdata.name == "user_data"

    def test_access_names(self) -> None:
        ctx = context_for(build_registry({}, {}, Defaults()).projects[0])
        service = Access(ctx, Principal("service:default", service=True))
        assert service.username == service.preferred_username == "global"
        jane = Access(ctx, Principal("jane"))
        assert jane.preferred_username == "jane"


class TestServiceTokens:
    """Read-only tokens for public websites."""

    def test_reads(self, multi: str) -> None:
        token = {"Authorization": f"Bearer {ALPHA_TOKEN}"}
        res = requests.get(
            f"{multi}/databrowser/data-search/freva/file",
            headers=on("alpha.test", token),
        )
        assert res.status_code == 200
        assert res.text.split()

    def test_only_its_own_project(self, multi: str) -> None:
        token = {"Authorization": f"Bearer {ALPHA_TOKEN}"}
        res = requests.get(
            f"{multi}/databrowser/data-search/freva/file",
            headers=on("beta.test", token),
        )
        assert res.status_code == 401

    def test_unknown_token(self, multi: str) -> None:
        res = requests.get(
            f"{multi}/stacapi/collections",
            headers=on("alpha.test", {"Authorization": "Bearer frv_guessed"}),
        )
        assert res.status_code == 401

    def test_cannot_write(self, multi: str) -> None:
        token = {"Authorization": f"Bearer {ALPHA_TOKEN}"}
        res = requests.post(
            f"{multi}/databrowser/flavours",
            json={"flavour_name": "x", "mapping": {"project": "p"}},
            headers=on("alpha.test", token),
        )
        assert res.status_code == 403
        assert "can only search" in res.json()["detail"]
        res = requests.get(
            f"{multi}/databrowser/extended-search/freva/file",
            params={"zarr_stream": True},
            headers=on("alpha.test", token),
        )
        assert res.status_code == 401


class TestSingleProject:
    """A deployment without projects: any login, no anonymous access."""

    def test_no_anonymous_access(self, test_server: str) -> None:
        for path in ("databrowser/data-search/freva/file", "stacapi/collections"):
            res = requests.get(f"{test_server}/{path}", headers=NO_AUTH)  # type: ignore
            assert res.status_code == 401, path

    def test_any_user(self, test_server: str) -> None:
        res = requests.get(
            f"{test_server}/databrowser/data-search/freva/file",
            headers=user("nobody"),
        )
        assert res.status_code == 200

    def test_service_token(self, test_server: str) -> None:
        res = requests.get(
            f"{test_server}/databrowser/data-search/freva/file",
            headers={"Authorization": f"Bearer {SERVICE_TOKEN}"},
        )
        assert res.status_code == 200

    def test_invalid_config_stops_the_server(self) -> None:
        from freva_rest.context import registry

        set_registry(None)
        try:
            with mock.patch.dict("os.environ", {"API_PROJECTS": "Not Valid"}):
                with pytest.raises(ValueError, match="invalid project configuration"):
                    registry()
        finally:
            set_registry(None)


class TestTokenCli:
    def test_new(self, capsys: pytest.CaptureFixture[str]) -> None:
        assert token_cli(["new"]) == 0
        token_line, hash_line = capsys.readouterr().out.splitlines()
        token = token_line.split()[-1]
        assert token.startswith("frv_")
        assert hash_line.split()[-1] == hash_token(token)

    def test_hash(self, capsys: pytest.CaptureFixture[str]) -> None:
        assert token_cli(["hash", "frv_abc"]) == 0
        assert capsys.readouterr().out.strip() == hash_token("frv_abc")
        assert token_cli(["hash", "abc"]) == 1
