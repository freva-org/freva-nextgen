"""Build the project registry from project files and environment variables.

Both fill the same model; precedence per key is defaults < file < env, so a
deployment can use files only, env only or both. Without any project the
registry holds one implicit project built from the settings that existed
before projects (single-project mode), so existing deployments keep
working unchanged.

The variables use freva-rest's ``API_`` prefix (``FREVA_*`` belongs to the
client and other tools). Global::

    API_PROJECTS=xces,nukleus            projects to serve
    API_PROJECTS_DIR=/etc/freva/projects one <id>.toml per project
    API_HOST_PATTERN={project}.freva.dkrz.de
    API_ROLE_PATTERN=freva.{project}     role a user needs (default)
    API_SEARCH_BACKEND=solr
    API_SEARCH_URL=http://solr:8983
    API_SHARED=cmip6,era5                shared collections

The services default to the existing ``API_SERVICES``. Per project, only
where it differs (``<ID>`` is the upper-cased ID)::

    API_PROJECT_<ID>_NAME, _HOSTS, _ROLE, _URL, _SERVICES, _SHARED,
    _SERVICE_TOKENS, _SEARCH_BACKEND, _SEARCH_URL, _MONGO_USER,
    _MONGO_PASSWORD, _OIDC_CLIENT_ID, _OIDC_CLIENT_SECRET

``_OIDC_CLIENT_ID`` (``[oidc] client_id`` in a file) gives the project its
own login client; without it the project uses the deployment's client.

``_SERVICE_TOKENS`` (and ``service_tokens`` in a file) hold SHA-256 hashes
of service tokens, never the tokens. ``API_SERVICE_TOKENS`` is the same for
the single project of a deployment without projects.

Every ``API_PROJECT_<ID>_*`` name is known, so an unknown one (a typo, or a
project that isn't declared) is an error. Secrets (the Mongo password) come
from the environment only, never from a project file.
:func:`build_registry` is pure; :func:`load_registry` adds the reading of
the environment and the files.
"""

import os
import re
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Tuple

from .model import (
    MongoSettings,
    OidcClient,
    Project,
    Registry,
    SearchSettings,
    normalise_host,
)
from .names import (
    Collections,
    InvalidProjectId,
    ProjectNames,
    project_names,
    validate_id,
)

PREFIX = "API_"
PROJECT_PREFIX = "API_PROJECT_"
PLACEHOLDER = "{project}"
SINGLE_PROJECT_ID = "default"
DEFAULT_ROLE_PATTERN = "freva.{project}"

_TOKEN_HASH = re.compile(r"^[0-9a-f]{64}$")

_PROJECT_KEYS = frozenset(
    {
        "NAME",
        "HOSTS",
        "ROLE",
        "URL",
        "SERVICES",
        "SHARED",
        "SERVICE_TOKENS",
        "SEARCH_BACKEND",
        "SEARCH_URL",
        "MONGO_USER",
        "MONGO_PASSWORD",
        "OIDC_CLIENT_ID",
        "OIDC_CLIENT_SECRET",
    }
)
_FILE_KEYS = frozenset(
    {"id", "name", "hosts", "role", "url", "services", "shared", "service_tokens"}
)
_FILE_TABLES = {
    "search": frozenset({"backend", "url"}),
    "mongo": frozenset({"user"}),
    "oidc": frozenset({"client_id"}),
}
_FILE_SECRETS = {
    "mongo": ("password", "MONGO_PASSWORD"),
    "oidc": ("client_secret", "OIDC_CLIENT_SECRET"),
}


class ProjectConfigError(ValueError):
    """The project configuration is invalid; lists every problem found."""

    def __init__(self, problems: List[str]) -> None:
        self.problems = problems
        super().__init__(
            "invalid project configuration:\n" + "\n".join(f"  - {p}" for p in problems)
        )


@dataclass(frozen=True)
class Defaults:
    """The settings from before projects existed (``API_*`` / api_config).

    They are the defaults for every project, and in single-project mode
    the whole configuration.
    """

    solr_core: str = "files"
    mongo_db: str = "search_stats"
    services: Tuple[str, ...] = ()
    search_url: str = ""
    search_backend: str = "solr"
    mongo_user: str = ""
    mongo_password: str = field(default="", repr=False)
    url: str = ""
    service_tokens: Tuple[str, ...] = ()


@dataclass(frozen=True)
class ProjectFile:
    """A parsed project file, with where it came from (for messages)."""

    data: Mapping[str, Any]
    source: str


def split_list(value: str) -> Tuple[str, ...]:
    """``"a, b,,c"`` -> ``("a", "b", "c")``; an empty string is empty."""
    return tuple(item.strip() for item in value.split(",") if item.strip())


def env_name(project_id: str, key: str) -> str:
    """The environment variable of a per-project setting."""
    return f"{PROJECT_PREFIX}{project_id.upper()}_{key}"


def parse_project_file(text: str, source: str) -> ProjectFile:
    """Parse the TOML of a project file; ``source`` names it in errors."""
    try:
        return ProjectFile(tomllib.loads(text), source)
    except tomllib.TOMLDecodeError as error:
        raise ProjectConfigError([f"{source}: not valid TOML: {error}"]) from None


def _file_problems(project_id: str, pfile: ProjectFile) -> List[str]:
    """Structural problems of one project file."""
    problems = []
    data, src = pfile.data, pfile.source
    if data.get("id", project_id) != project_id:
        problems.append(
            f"{src}: id {data.get('id')!r} does not match the file name "
            f"({project_id!r})"
        )
    for key, value in data.items():
        if key in _FILE_TABLES:
            if not isinstance(value, dict):
                problems.append(f"{src}: [{key}] must be a table")
                continue
            for sub in value:
                secret, variable = _FILE_SECRETS.get(key, ("", ""))
                if sub == secret:
                    problems.append(
                        f"{src}: [{key}] {secret} is not allowed in a file; "
                        f"set {env_name(project_id, variable)}"
                    )
                elif sub not in _FILE_TABLES[key]:
                    problems.append(f"{src}: unknown key [{key}] {sub}")
        elif key not in _FILE_KEYS:
            problems.append(f"{src}: unknown key {key!r}")
    for key in ("hosts", "services", "shared", "service_tokens"):
        value = data.get(key)
        if value is not None and not (
            isinstance(value, list) and all(isinstance(v, str) for v in value)
        ):
            problems.append(f"{src}: {key} must be a list of strings")
    return problems


def _env_problems(env: Mapping[str, str], project_ids: List[str]) -> List[str]:
    """Unknown API_PROJECT_<ID>_* variables: most likely typos."""
    problems = []
    known = {pid.upper() for pid in project_ids}
    for name in sorted(env):
        if not name.startswith(PROJECT_PREFIX):
            continue
        pid_upper, _, key = name[len(PROJECT_PREFIX) :].partition("_")
        if pid_upper not in known:
            problems.append(f"{name}: no project {pid_upper.lower()!r} is declared")
        elif key not in _PROJECT_KEYS:
            problems.append(f"{name}: unknown setting {key!r}")
    return problems


def _expand(pattern: str, project_id: str) -> str:
    # str.replace, not str.format: other braces in a pattern stay literal.
    return pattern.replace(PLACEHOLDER, project_id)


def _single_project(defaults: Defaults) -> Registry:
    """The implicit project of a deployment without projects."""
    names = ProjectNames(
        id=SINGLE_PROJECT_ID,
        collections=Collections(files=defaults.solr_core, latest="latest"),
        mongo_db=defaults.mongo_db,
        web_db=None,
    )
    project = Project(
        id=SINGLE_PROJECT_ID,
        name=SINGLE_PROJECT_ID,
        names=names,
        hosts=(),
        role=None,
        url=defaults.url,
        services=defaults.services,
        search=SearchSettings(defaults.search_backend, defaults.search_url),
        mongo=MongoSettings(defaults.mongo_user, defaults.mongo_password),
        service_tokens=defaults.service_tokens,
        any_host=True,
    )
    return Registry((project,))


def _build_project(
    project_id: str,
    env: Mapping[str, str],
    pfile: Optional[ProjectFile],
    defaults: Defaults,
    shared: Tuple[str, ...],
    problems: List[str],
) -> Project:
    data: Mapping[str, Any] = pfile.data if pfile else {}

    def setting(key: str, file_value: Any, default: Any) -> Any:
        """defaults < file < env, for one key."""
        var = env_name(project_id, key)
        if var in env:
            return env[var]
        return default if file_value is None else file_value

    def as_tuple(value: Any) -> Tuple[str, ...]:
        return split_list(value) if isinstance(value, str) else tuple(value)

    host_pattern = env.get(f"{PREFIX}HOST_PATTERN")
    role_pattern = env.get(f"{PREFIX}ROLE_PATTERN", DEFAULT_ROLE_PATTERN)
    search = data.get("search", {})
    mongo = data.get("mongo", {})
    oidc_id = str(setting("OIDC_CLIENT_ID", data.get("oidc", {}).get("client_id"), ""))
    oidc_secret = env.get(env_name(project_id, "OIDC_CLIENT_SECRET"), "")
    if oidc_secret and not oidc_id:
        problems.append(
            f"{env_name(project_id, 'OIDC_CLIENT_SECRET')}: set without a "
            "client id for the project"
        )

    hosts = as_tuple(
        setting(
            "HOSTS",
            data.get("hosts"),
            [_expand(host_pattern, project_id)] if host_pattern else [],
        )
    )
    if not hosts:
        problems.append(
            f"project {project_id!r} has no hosts: set "
            f"{env_name(project_id, 'HOSTS')}, hosts in its file, or "
            f"{PREFIX}HOST_PATTERN"
        )
    role = str(setting("ROLE", data.get("role"), _expand(role_pattern, project_id)))
    if not role.strip():
        problems.append(f"project {project_id!r} has an empty role")
    url = str(setting("URL", data.get("url"), f"https://{hosts[0]}" if hosts else ""))
    if hosts and not url.startswith(("http://", "https://")):
        problems.append(f"project {project_id!r}: url {url!r} is not an http(s) URL")
    tokens = as_tuple(setting("SERVICE_TOKENS", data.get("service_tokens"), ()))
    problems += token_hash_problems(f"project {project_id!r}", tokens)
    own_shared = as_tuple(setting("SHARED", data.get("shared"), shared))
    for name in own_shared:
        if name not in shared:
            problems.append(
                f"project {project_id!r} searches shared collection {name!r}, "
                f"which is not declared in {PREFIX}SHARED"
            )
    return Project(
        id=project_id,
        name=setting("NAME", data.get("name"), project_id),
        names=project_names(project_id),
        hosts=tuple(normalise_host(h) for h in hosts),
        role=role.strip(),
        url=url.rstrip("/"),
        services=as_tuple(setting("SERVICES", data.get("services"), defaults.services)),
        search=SearchSettings(
            backend=setting(
                "SEARCH_BACKEND",
                search.get("backend"),
                env.get(f"{PREFIX}SEARCH_BACKEND", defaults.search_backend),
            ),
            url=setting(
                "SEARCH_URL",
                search.get("url"),
                env.get(f"{PREFIX}SEARCH_URL", defaults.search_url),
            ),
        ),
        mongo=MongoSettings(
            user=setting("MONGO_USER", mongo.get("user"), defaults.mongo_user),
            password=env.get(
                env_name(project_id, "MONGO_PASSWORD"), defaults.mongo_password
            ),
        ),
        shared=own_shared,
        service_tokens=tokens,
        oidc=OidcClient(oidc_id, oidc_secret) if oidc_id else None,
    )


def token_hash_problems(owner: str, hashes: Tuple[str, ...]) -> List[str]:
    """Service token hashes that aren't SHA-256 hex digests."""
    problems = []
    for value in hashes:
        if value.startswith("frv_"):
            problems.append(
                f"{owner}: a service token is configured, not its hash; "
                "configure the output of `freva-rest-token hash` instead"
            )
        elif not _TOKEN_HASH.match(value):
            problems.append(f"{owner}: {value!r} is not a SHA-256 hex digest")
    return problems


def build_registry(
    env: Mapping[str, str],
    files: Mapping[str, ProjectFile],
    defaults: Defaults,
) -> Registry:
    """Build and validate the registry. Pure: no I/O.

    Parameters
    ----------
    env:
        The environment (only the ``API_`` variables above are read).
    files:
        Parsed project files by project ID (the file name without suffix).
    defaults:
        The settings from before projects existed.

    Raises
    ------
    ProjectConfigError
        Listing every problem found, each naming its variable or file.
    """
    problems: List[str] = []
    declared = list(split_list(env.get(f"{PREFIX}PROJECTS", "")))
    project_ids = declared + sorted(set(files) - set(declared))
    for pid in project_ids:
        try:
            validate_id(pid)
        except InvalidProjectId as error:
            problems.append(str(error))
    problems += _env_problems(env, project_ids)
    if not project_ids:
        problems += token_hash_problems(
            f"{PREFIX}SERVICE_TOKENS", defaults.service_tokens
        )
        if problems:
            raise ProjectConfigError(problems)
        return _single_project(defaults)
    if defaults.service_tokens:
        problems.append(
            f"{PREFIX}SERVICE_TOKENS: only for a deployment without projects, "
            f"use {PROJECT_PREFIX}<ID>_SERVICE_TOKENS"
        )

    shared = split_list(env.get(f"{PREFIX}SHARED", ""))
    for name in shared:
        try:
            validate_id(name, what="shared collection name")
        except InvalidProjectId as error:
            problems.append(f"{PREFIX}SHARED: {error}")
    for pattern_var in ("HOST_PATTERN", "ROLE_PATTERN"):
        pattern = env.get(f"{PREFIX}{pattern_var}")
        if pattern is not None and PLACEHOLDER not in pattern:
            problems.append(f"{PREFIX}{pattern_var}: must contain {PLACEHOLDER}")
    for pid, pfile in sorted(files.items()):
        problems += _file_problems(pid, pfile)
    if problems:
        raise ProjectConfigError(problems)

    projects = [
        _build_project(pid, env, files.get(pid), defaults, shared, problems)
        for pid in project_ids
    ]
    owners: Dict[str, str] = {}
    for project in projects:
        for host in project.hosts:
            if host in owners:
                problems.append(
                    f"host {host!r} is claimed by projects {owners[host]!r} "
                    f"and {project.id!r}"
                )
            owners.setdefault(host, project.id)
    if problems:
        raise ProjectConfigError(problems)
    return Registry(tuple(projects), shared=shared)


def read_project_files(directory: Path) -> Dict[str, ProjectFile]:
    """Read every ``<id>.toml`` in ``directory``."""
    if not directory.is_dir():
        raise ProjectConfigError(
            [f"{PREFIX}PROJECTS_DIR: {directory} is not a directory"]
        )
    return {
        path.stem: parse_project_file(path.read_text(encoding="utf-8"), str(path))
        for path in sorted(directory.glob("*.toml"))
    }


def load_registry(
    defaults: Defaults, env: Optional[Mapping[str, str]] = None
) -> Registry:
    """Read the environment and the project files, build the registry."""
    env = os.environ if env is None else env
    directory = env.get(f"{PREFIX}PROJECTS_DIR")
    files = read_project_files(Path(directory)) if directory else {}
    return build_registry(env, files, defaults)
