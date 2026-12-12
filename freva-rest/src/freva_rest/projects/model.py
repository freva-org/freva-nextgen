"""The project registry: which projects exist and which host selects which."""

from dataclasses import dataclass, field
from typing import Optional, Tuple

from .names import Collections, ProjectNames, shared_collections


class UnknownHost(LookupError):
    """No project is served under the requested host name."""


@dataclass(frozen=True)
class SearchSettings:
    """Where a project's search index lives."""

    backend: str
    """Name of the search backend, e.g. ``solr``."""

    url: str
    """Base URL of the backend."""


@dataclass(frozen=True)
class MongoSettings:
    """The Mongo role a project connects with."""

    user: str
    password: str = field(repr=False)


@dataclass(frozen=True)
class OidcClient:
    """The OIDC client a project logs in with."""

    client_id: str
    client_secret: str = field(default="", repr=False)


@dataclass(frozen=True)
class Project:
    """One project (tenant) served by this freva-rest."""

    id: str
    name: str
    names: ProjectNames
    hosts: Tuple[str, ...]
    """Normalised host names that select this project."""

    role: Optional[str]
    """The role (OIDC ``roles`` claim) a user needs to use the project;
    ``None``: anyone who can log in (single-project mode)."""

    url: str
    """Public base URL of the project, for the links the API hands out;
    empty: the deployment's ``API_PROXY``."""

    services: Tuple[str, ...]
    search: SearchSettings
    mongo: MongoSettings
    shared: Tuple[str, ...] = ()
    """Names of the shared collections this project searches."""

    service_tokens: Tuple[str, ...] = ()
    """SHA-256 hashes (hex) of the read-only service tokens of the project,
    e.g. the one a public website's web server adds to its requests."""

    oidc: Optional[OidcClient] = None
    """The project's own OIDC client; ``None``: the deployment's client."""

    any_host: bool = False
    """Single-project mode: the project answers on every host."""

    @property
    def search_collections(self) -> Tuple[Collections, ...]:
        """Own collections first, then the shared ones, in declared order."""
        return (self.names.collections,) + tuple(
            shared_collections(name) for name in self.shared
        )


def normalise_host(host: str) -> str:
    """Lower-case host name without port and without a trailing dot.

    Accepts the value of an HTTP Host header: ``Example.org:443``,
    ``example.org.`` and ``[::1]:7777`` become ``example.org``,
    ``example.org`` and ``::1``.
    """
    host = host.strip().lower()
    if host.startswith("["):
        return host[1:].split("]", 1)[0]
    if host.count(":") == 1:
        host = host.split(":", 1)[0]
    return host.rstrip(".")


@dataclass(frozen=True)
class Registry:
    """All projects of this deployment. Built once, at startup."""

    projects: Tuple[Project, ...]
    shared: Tuple[str, ...] = ()
    """All declared shared collection names."""

    @property
    def single_project(self) -> bool:
        """True if the deployment runs without projects (one implicit one)."""
        return len(self.projects) == 1 and self.projects[0].any_host

    def get(self, project_id: str) -> Project:
        """The project with this ID; ``KeyError`` if there is none."""
        for project in self.projects:
            if project.id == project_id:
                return project
        raise KeyError(project_id)

    def by_host(self, host: str) -> Project:
        """The project served under ``host`` (the HTTP Host header).

        Raises
        ------
        UnknownHost
            If no project claims the host. There is deliberately no default
            project outside single-project mode.
        """
        if self.single_project:
            return self.projects[0]
        wanted = normalise_host(host)
        for project in self.projects:
            if wanted in project.hosts:
                return project
        raise UnknownHost(f"no project is served under host {wanted!r}")
