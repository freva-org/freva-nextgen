"""Tests for the project registry and the naming contract."""

from pathlib import Path
from typing import Dict

import pytest

from freva_rest.projects import (
    Collections,
    Defaults,
    InvalidProjectId,
    MongoCollections,
    ProjectConfigError,
    ProjectFile,
    Registry,
    UnknownHost,
    build_registry,
    load_registry,
    normalise_host,
    parse_project_file,
    project_names,
    shared_collections,
    validate_id,
)
from freva_rest.projects.access import (
    ADMIN,
    SEARCH,
    USER_SCOPES,
    USERDATA,
    Principal,
    hash_token,
    is_admin,
    is_member,
    is_service_token,
    login_scopes,
    may,
    new_service_token,
    service_principal,
)
from freva_rest.projects.load import read_project_files

DEFAULTS = Defaults(
    solr_core="files",
    mongo_db="search_stats",
    services=("databrowser",),
    search_url="http://solr:8983",
    mongo_user="mongo",
    mongo_password="secret",
)
HASH = hash_token("frv_one")
HASH2 = hash_token("frv_two")

MULTI = {
    "API_PROJECTS": "xces,nukleus",
    "API_HOST_PATTERN": "{project}.freva.dkrz.de",
}


def pfile(text: str, source: str = "p.toml") -> ProjectFile:
    return parse_project_file(text, source)


def problems_of(env: Dict[str, str], files: Dict[str, ProjectFile] = {}) -> str:
    with pytest.raises(ProjectConfigError) as error:
        build_registry(env, files, DEFAULTS)
    return str(error.value)


class TestNames:
    @pytest.mark.parametrize("value", ["xces", "nukleus", "a1", "c" + "x" * 30])
    def test_valid_ids(self, value: str) -> None:
        assert validate_id(value) == value

    @pytest.mark.parametrize(
        "value",
        ["", "x", "Xces", "x-ces", "x_ces", "1xces", "x ces", "c" + "x" * 31],
    )
    def test_invalid_ids(self, value: str) -> None:
        with pytest.raises(InvalidProjectId, match="must match"):
            validate_id(value)

    def test_reserved(self) -> None:
        with pytest.raises(InvalidProjectId, match="reserved"):
            validate_id("shared")

    def test_project_names(self) -> None:
        names = project_names("xces")
        assert names.collections == Collections("xces_files", "xces_latest")
        assert names.mongo_db == "freva_xces"
        assert names.web_db == "freva_web_xces"

    def test_project_names_validate(self) -> None:
        with pytest.raises(InvalidProjectId):
            project_names("x_ces")

    def test_shared_collections(self) -> None:
        assert shared_collections("cmip6") == Collections(
            "shared_cmip6_files", "shared_cmip6_latest"
        )
        with pytest.raises(InvalidProjectId, match="shared collection name"):
            shared_collections("CMIP6")

    def test_mongo_collections_keep_their_names(self) -> None:
        # Renaming these would need a data migration in every deployment.
        assert MongoCollections.SEARCH_QUERIES == "search_queries"
        assert MongoCollections.ZARR_SHARED_KEYS == "zarr_shared_keys"
        assert MongoCollections.USER_DATA == "user_data"
        assert MongoCollections.CUSTOM_FLAVOURS == "custom_flavours"


class TestHosts:
    @pytest.mark.parametrize(
        "host, expected",
        [
            ("Example.ORG", "example.org"),
            ("example.org:443", "example.org"),
            ("example.org.", "example.org"),
            (" example.org ", "example.org"),
            ("[::1]:7777", "::1"),
            ("[::1]", "::1"),
            ("10.0.0.1:80", "10.0.0.1"),
        ],
    )
    def test_normalise(self, host: str, expected: str) -> None:
        assert normalise_host(host) == expected


class TestSingleProject:
    def test_no_projects_means_the_old_setup(self) -> None:
        registry = build_registry({}, {}, DEFAULTS)
        assert registry.single_project
        project = registry.by_host("anything.example.org")
        assert project.id == "default"
        assert project.names.collections == Collections("files", "latest")
        assert project.names.mongo_db == "search_stats"
        assert project.names.web_db is None
        assert project.role is None
        assert project.url == ""
        assert project.services == ("databrowser",)
        assert project.search.url == "http://solr:8983"
        assert project.mongo.user == "mongo"
        assert registry.get("default") is project

    def test_other_variables_are_ignored(self) -> None:
        registry = build_registry({"PATH": "/bin", "API_X": "1"}, {}, DEFAULTS)
        assert registry.single_project

    def test_settings_of_an_undeclared_project_are_reported(self) -> None:
        text = problems_of({"API_PROJECT_XCES_HOSTS": "x.org"})
        assert "API_PROJECT_XCES_HOSTS: no project 'xces' is declared" in text

    def test_other_freva_variables_are_left_alone(self) -> None:
        env = {"FREVA_CONFIG": "/x", "FREVA_NO_RICH_PANELS": "1", "API_DEBUG": "1"}
        assert build_registry(env, {}, DEFAULTS).single_project


class TestFromEnvironment:
    def test_patterns_only(self) -> None:
        registry = build_registry(MULTI, {}, DEFAULTS)
        assert not registry.single_project
        xces = registry.by_host("xces.freva.dkrz.de:443")
        assert xces.id == "xces"
        assert xces.name == "xces"
        assert xces.hosts == ("xces.freva.dkrz.de",)
        assert xces.role == "freva.xces"
        assert xces.url == "https://xces.freva.dkrz.de"
        assert xces.service_tokens == ()
        assert xces.services == ("databrowser",)
        assert xces.search.backend == "solr"
        assert xces.search.url == "http://solr:8983"
        assert xces.mongo.user == "mongo"
        assert xces.mongo.password == "secret"
        assert xces.names.mongo_db == "freva_xces"
        assert registry.by_host("nukleus.freva.dkrz.de").id == "nukleus"
        assert [p.id for p in registry.projects] == ["xces", "nukleus"]

    def test_unknown_host(self) -> None:
        registry = build_registry(MULTI, {}, DEFAULTS)
        with pytest.raises(UnknownHost, match="evil.example.org"):
            registry.by_host("evil.example.org")
        with pytest.raises(KeyError):
            registry.get("other")

    def test_global_settings(self) -> None:
        env = {
            **MULTI,
            "API_ROLE_PATTERN": "freva-{project}-user",
            "API_SEARCH_BACKEND": "elastic",
            "API_SEARCH_URL": "http://es:9200",
        }
        xces = build_registry(env, {}, DEFAULTS).get("xces")
        assert xces.role == "freva-xces-user"
        assert xces.services == DEFAULTS.services  # API_SERVICES, via defaults
        assert xces.search.backend == "elastic"
        assert xces.search.url == "http://es:9200"

    def test_per_project_settings(self) -> None:
        env = {
            **MULTI,
            "API_PROJECT_XCES_NAME": "XCES",
            "API_PROJECT_XCES_HOSTS": "xces.freva.dkrz.de, XCES.dkrz.de",
            "API_PROJECT_XCES_ROLE": "x-users",
            "API_PROJECT_XCES_URL": "https://xces.dkrz.de/",
            "API_PROJECT_XCES_SERVICE_TOKENS": f"{HASH}, {HASH2}",
            "API_PROJECT_XCES_SERVICES": "",
            "API_PROJECT_XCES_SEARCH_BACKEND": "solr",
            "API_PROJECT_XCES_SEARCH_URL": "http://other:8983",
            "API_PROJECT_XCES_MONGO_USER": "freva_xces",
            "API_PROJECT_XCES_MONGO_PASSWORD": "xces-secret",
        }
        registry = build_registry(env, {}, DEFAULTS)
        xces = registry.get("xces")
        assert xces.name == "XCES"
        assert xces.hosts == ("xces.freva.dkrz.de", "xces.dkrz.de")
        assert registry.by_host("xces.dkrz.de") is xces
        assert xces.role == "x-users"
        assert xces.url == "https://xces.dkrz.de"
        assert xces.service_tokens == (HASH, HASH2)
        assert xces.services == ()  # set, but empty: no services
        assert xces.search.url == "http://other:8983"
        assert xces.mongo.user == "freva_xces"
        assert xces.mongo.password == "xces-secret"
        assert "xces-secret" not in repr(xces)
        # The other project keeps the defaults.
        assert registry.get("nukleus").mongo.password == "secret"

    def test_shared_collections(self) -> None:
        env = {
            **MULTI,
            "API_SHARED": "cmip6,era5",
            "API_PROJECT_NUKLEUS_SHARED": "era5",
        }
        registry = build_registry(env, {}, DEFAULTS)
        assert registry.shared == ("cmip6", "era5")
        xces = registry.get("xces")
        assert xces.shared == ("cmip6", "era5")
        assert xces.search_collections == (
            Collections("xces_files", "xces_latest"),
            Collections("shared_cmip6_files", "shared_cmip6_latest"),
            Collections("shared_era5_files", "shared_era5_latest"),
        )
        assert registry.get("nukleus").shared == ("era5",)


class TestFromFiles:
    def test_file_only_project(self) -> None:
        files = {
            "xces": pfile(
                f"""
                id = "xces"
                name = "XCES"
                hosts = ["xces.dkrz.de"]
                role = "xces-members"
                service_tokens = ["{HASH}"]
                services = ["databrowser", "history"]
                [search]
                url = "http://solr-a:8983"
                [mongo]
                user = "freva_xces"
                """
            )
        }
        registry = build_registry({}, files, DEFAULTS)
        xces = registry.by_host("xces.dkrz.de")
        assert xces.name == "XCES"
        assert xces.services == ("databrowser", "history")
        assert xces.search.url == "http://solr-a:8983"
        assert xces.mongo.user == "freva_xces"
        assert xces.role == "xces-members"
        assert xces.service_tokens == (HASH,)

    def test_environment_wins_over_file(self) -> None:
        files = {"xces": pfile('hosts = ["a.dkrz.de"]\nname = "From file"')}
        env = {
            "API_PROJECT_XCES_HOSTS": "b.dkrz.de",
            "API_PROJECT_XCES_NAME": "From env",
        }
        xces = build_registry(env, files, DEFAULTS).get("xces")
        assert xces.hosts == ("b.dkrz.de",)
        assert xces.name == "From env"

    def test_file_wins_over_pattern(self) -> None:
        files = {"xces": pfile('hosts = ["own.dkrz.de"]')}
        registry = build_registry(MULTI, files, DEFAULTS)
        assert registry.get("xces").hosts == ("own.dkrz.de",)
        assert registry.get("nukleus").hosts == ("nukleus.freva.dkrz.de",)

    def test_files_and_env_projects_combine(self) -> None:
        files = {"clint": pfile('hosts = ["clint.dkrz.de"]')}
        registry = build_registry(MULTI, files, DEFAULTS)
        assert [p.id for p in registry.projects] == ["xces", "nukleus", "clint"]

    def test_read_and_load(self, tmp_path: Path) -> None:
        (tmp_path / "xces.toml").write_text('hosts = ["xces.dkrz.de"]\n')
        (tmp_path / "notes.txt").write_text("ignored")
        files = read_project_files(tmp_path)
        assert list(files) == ["xces"]
        assert files["xces"].source.endswith("xces.toml")
        registry = load_registry(DEFAULTS, {"API_PROJECTS_DIR": str(tmp_path)})
        assert registry.by_host("xces.dkrz.de").id == "xces"

    def test_load_from_os_environ(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("API_PROJECTS", "xces")
        monkeypatch.setenv("API_HOST_PATTERN", "{project}.example.org")
        registry = load_registry(DEFAULTS)
        assert registry.by_host("xces.example.org").id == "xces"

    def test_missing_directory(self, tmp_path: Path) -> None:
        with pytest.raises(ProjectConfigError, match="is not a directory"):
            load_registry(DEFAULTS, {"API_PROJECTS_DIR": str(tmp_path / "no")})


class TestValidation:
    def test_invalid_and_reserved_ids(self) -> None:
        text = problems_of({"API_PROJECTS": "x-ces,shared"})
        assert "'x-ces' is invalid" in text
        assert "'shared' is reserved" in text

    def test_unknown_variables(self) -> None:
        text = problems_of(
            {
                **MULTI,
                "API_PROJECT_XCES_HOST": "a.org",
                "API_PROJECT_OTHER_HOSTS": "b.org",
            }
        )
        assert "API_PROJECT_XCES_HOST: unknown setting 'HOST'" in text
        assert "API_PROJECT_OTHER_HOSTS: no project 'other' is declared" in text

    def test_no_hosts(self) -> None:
        text = problems_of({"API_PROJECTS": "xces"})
        assert "project 'xces' has no hosts" in text
        assert "API_PROJECT_XCES_HOSTS" in text

    def test_patterns_need_the_placeholder(self) -> None:
        text = problems_of(
            {
                "API_PROJECTS": "xces",
                "API_HOST_PATTERN": "freva.dkrz.de",
                "API_ROLE_PATTERN": "freva",
            }
        )
        assert "API_HOST_PATTERN: must contain {project}" in text
        assert "API_ROLE_PATTERN: must contain {project}" in text

    def test_host_claimed_twice(self) -> None:
        env = {
            **MULTI,
            "API_PROJECT_NUKLEUS_HOSTS": "XCES.freva.dkrz.de",
        }
        text = problems_of(env)
        assert (
            "'xces.freva.dkrz.de' is claimed by projects 'xces' and 'nukleus'" in text
        )

    def test_shared_collections(self) -> None:
        text = problems_of(
            {**MULTI, "API_SHARED": "cmip6,CMIP7", "API_PROJECT_XCES_SHARED": "era5"}
        )
        assert "API_SHARED: shared collection name 'CMIP7' is invalid" in text
        env = {**MULTI, "API_SHARED": "cmip6", "API_PROJECT_XCES_SHARED": "era5"}
        assert "shared collection 'era5', which is not declared" in problems_of(env)

    def test_bad_files(self) -> None:
        files = {
            "xces": pfile(
                """
                id = "nukleus"
                colour = "blue"
                hosts = "xces.dkrz.de"
                search = "solr"
                [mongo]
                user = "u"
                password = "p"
                port = 1
                """,
                source="xces.toml",
            ),
            "clint": pfile('[search]\nengine = "x"\nservices = [1]', "clint.toml"),
        }
        text = problems_of({}, files)
        assert "xces.toml: id 'nukleus' does not match the file name ('xces')" in text
        assert "xces.toml: unknown key 'colour'" in text
        assert "xces.toml: hosts must be a list of strings" in text
        assert "xces.toml: [search] must be a table" in text
        assert "API_PROJECT_XCES_MONGO_PASSWORD" in text
        assert "xces.toml: unknown key [mongo] port" in text
        assert "clint.toml: unknown key [search] engine" in text
        assert "clint.toml: unknown key [search] services" in text

    def test_bad_toml(self) -> None:
        with pytest.raises(ProjectConfigError, match="bad.toml: not valid TOML"):
            pfile("hosts = [", source="bad.toml")

    def test_every_problem_is_reported(self) -> None:
        error = None
        try:
            build_registry(
                {"API_PROJECTS": "x-y,shared", "API_PROJECT_ZZ_HOSTS": "a"},
                {},
                DEFAULTS,
            )
        except ProjectConfigError as exc:
            error = exc
        assert error is not None
        assert len(error.problems) == 3


class TestServiceTokenConfig:
    def test_single_project_tokens(self) -> None:
        defaults = Defaults(service_tokens=(HASH,), url="https://freva.example.org")
        project = build_registry({}, {}, defaults).by_host("x")
        assert project.service_tokens == (HASH,)
        assert project.url == "https://freva.example.org"

    def test_a_token_instead_of_its_hash(self) -> None:
        text = problems_of({**MULTI, "API_PROJECT_XCES_SERVICE_TOKENS": "frv_secret"})
        assert "a service token is configured, not its hash" in text
        assert "frv_secret" not in text

    def test_not_a_hash(self) -> None:
        text = problems_of({**MULTI, "API_PROJECT_XCES_SERVICE_TOKENS": "abc"})
        assert "'abc' is not a SHA-256 hex digest" in text
        with pytest.raises(ProjectConfigError, match="not a SHA-256"):
            build_registry({}, {}, Defaults(service_tokens=("abc",)))

    def test_global_tokens_need_single_project_mode(self) -> None:
        with pytest.raises(ProjectConfigError, match="API_SERVICE_TOKENS: only"):
            build_registry(MULTI, {}, Defaults(service_tokens=(HASH,)))

    def test_bad_role_and_url(self) -> None:
        text = problems_of(
            {
                **MULTI,
                "API_PROJECT_XCES_ROLE": " ",
                "API_PROJECT_XCES_URL": "xces.dkrz.de",
            }
        )
        assert "project 'xces' has an empty role" in text
        assert "url 'xces.dkrz.de' is not an http(s) URL" in text


class TestAccess:
    def registry(self) -> Registry:
        env = {**MULTI, "API_PROJECT_XCES_SERVICE_TOKENS": HASH}
        return build_registry(env, {}, DEFAULTS)

    def test_tokens(self) -> None:
        token = new_service_token()
        assert is_service_token(token)
        assert not is_service_token("eyJhbGciOi.x.y")
        assert hash_token(token) != hash_token(new_service_token())
        assert len(hash_token(token)) == 64

    def test_service_principal(self) -> None:
        registry = self.registry()
        xces, nukleus = registry.get("xces"), registry.get("nukleus")
        principal = service_principal(xces, "frv_one")
        assert principal is not None
        assert principal.name == "service:xces" and principal.service
        assert principal.scopes == {SEARCH} and not principal.admin
        assert service_principal(xces, "frv_two") is None
        assert service_principal(nukleus, "frv_one") is None
        assert may(principal, xces, SEARCH)
        assert not may(principal, xces, USERDATA)
        assert not may(principal, nukleus, SEARCH)

    def test_users(self) -> None:
        registry = self.registry()
        xces = registry.get("xces")
        member = Principal(
            "jane", frozenset({"freva.xces", "offline_access"}), scopes=USER_SCOPES
        )
        other = Principal("joe", frozenset({"freva.nukleus"}), scopes=USER_SCOPES)
        roles = frozenset({"freva.admin"})
        assert is_admin(roles, "freva.admin") and not is_admin(roles, "")
        admin = Principal("boss", roles, scopes=login_scopes(True))
        assert admin.admin and ADMIN not in login_scopes(False)
        assert may(member, xces, USERDATA)
        assert not is_member(other, xces) and not may(other, xces, SEARCH)
        assert may(admin, xces, ADMIN)

    def test_bound_tokens(self) -> None:
        registry = self.registry()
        xces, nukleus = registry.get("xces"), registry.get("nukleus")
        token = Principal(
            "jane",
            frozenset({"freva.xces", "freva.nukleus"}),
            scopes=frozenset({SEARCH}),
            project="xces",
        )
        assert may(token, xces, SEARCH)
        assert not may(token, nukleus, SEARCH)
        assert not may(token, xces, USERDATA)
        lost_role = Principal("jane", scopes=frozenset({SEARCH}), project="xces")
        assert not may(lost_role, xces, SEARCH)

    def test_single_project_needs_only_a_login(self) -> None:
        project = build_registry({}, {}, DEFAULTS).by_host("x")
        assert may(Principal("anyone", scopes=USER_SCOPES), project, USERDATA)


class TestOidcClients:
    def test_env_and_file(self) -> None:
        files = {
            "nukleus": pfile(
                'hosts = ["nukleus.dkrz.de"]\n[oidc]\nclient_id = "freva-nukleus"'
            )
        }
        env = {
            **MULTI,
            "API_PROJECT_XCES_OIDC_CLIENT_ID": "freva-xces",
            "API_PROJECT_XCES_OIDC_CLIENT_SECRET": "s3cret",
        }
        registry = build_registry(env, files, DEFAULTS)
        xces = registry.get("xces")
        assert xces.oidc is not None and xces.oidc.client_id == "freva-xces"
        assert xces.oidc.client_secret == "s3cret"
        assert "s3cret" not in repr(xces)
        nukleus = registry.get("nukleus").oidc
        assert nukleus is not None and nukleus.client_secret == ""

    def test_problems(self) -> None:
        text = problems_of({**MULTI, "API_PROJECT_XCES_OIDC_CLIENT_SECRET": "s"})
        assert "OIDC_CLIENT_SECRET: set without a client id" in text
        text = problems_of(
            MULTI,
            {"nukleus": pfile('[oidc]\nclient_id = "x"\nclient_secret = "s"')},
        )
        assert "[oidc] client_secret is not allowed in a file" in text
