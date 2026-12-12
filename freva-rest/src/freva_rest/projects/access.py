"""Who may do what in a project. Pure: no I/O, no web framework.

Callers and what they may do:

- **Users with an OIDC login** (a broker token). Their token carries a flat
  ``roles`` list (Keycloak realm/client roles and groups, Entra app roles).
  They get every scope except ``admin``; admins get ``admin`` too.
- **API tokens** (``frvt_...``), created by a logged-in user for scripts
  and batch jobs: the scopes chosen at creation, the roles of the user at
  creation, bound to one project.
- **Service tokens** (``frv_...`` from the configuration, or API tokens of
  kind ``service`` created by an admin): ``search`` only, bound to one
  project. A public website's web server adds one to its requests.

A request needs the endpoint's scope, and the caller must belong to the
project: tokens bound to a project only work there, users need the
project's role (unless the project has none, or they are admins).

Configured service tokens are SHA-256 hashes, so the configuration can live
in git; only the web server that sends the token knows it.
"""

import hashlib
import hmac
import secrets
from dataclasses import dataclass
from typing import Final, FrozenSet, Optional

from .model import Project

SERVICE_TOKEN_PREFIX: Final = "frv_"

SEARCH: Final = "search"
"""Search: databrowser, STAC, intake, metadata, flavour listings."""
ZARR: Final = "zarr"
"""Load and stream data; runs as the user's system account."""
USERDATA: Final = "userdata"
"""Add and delete one's own user data."""
FLAVOURS: Final = "flavours"
"""Manage one's own flavours."""
PLUGINS: Final = "plugins"
"""Submit plugin runs and read one's own history."""
ADMIN: Final = "admin"
"""Global flavours, other users' tokens and runs."""

SCOPES: Final = (SEARCH, ZARR, USERDATA, FLAVOURS, PLUGINS, ADMIN)
USER_SCOPES: Final = frozenset(SCOPES) - {ADMIN}
"""What a logged-in user may do; admins get ADMIN as well."""
SERVICE_SCOPES: Final = frozenset({SEARCH})
"""What a service may do."""


def new_service_token() -> str:
    """A new random service token for the configuration."""
    return SERVICE_TOKEN_PREFIX + secrets.token_urlsafe(32)


def hash_token(token: str) -> str:
    """The SHA-256 hex digest under which a token is stored."""
    return hashlib.sha256(token.encode()).hexdigest()


def is_service_token(token: str) -> bool:
    """Whether a bearer token is a configured service token."""
    return token.startswith(SERVICE_TOKEN_PREFIX)


@dataclass(frozen=True)
class Principal:
    """The caller of a request."""

    name: str
    """User name, or ``service:<name>`` for a service."""

    roles: FrozenSet[str] = frozenset()
    service: bool = False
    scopes: FrozenSet[str] = frozenset()
    project: Optional[str] = None
    """The project a token is bound to; ``None``: a login, any project."""

    @property
    def admin(self) -> bool:
        """Admin of every project."""
        return ADMIN in self.scopes


def is_admin(roles: FrozenSet[str], admin_role: str) -> bool:
    """Whether these roles make a user an admin."""
    return bool(admin_role) and admin_role in roles


def login_scopes(admin: bool) -> FrozenSet[str]:
    """The scopes of a user who logged in through OIDC."""
    return USER_SCOPES | {ADMIN} if admin else USER_SCOPES


def service_principal(project: Project, token: str) -> Optional[Principal]:
    """The principal of a configured service token of ``project``;
    ``None`` if the token is not one of the project's."""
    digest = hash_token(token)
    # compare with every hash, without returning early: constant time
    found = False
    for configured in project.service_tokens:
        found |= hmac.compare_digest(digest, configured)
    if not found:
        return None
    return Principal(
        name=f"service:{project.id}",
        service=True,
        scopes=SERVICE_SCOPES,
        project=project.id,
    )


def is_member(principal: Principal, project: Project) -> bool:
    """Whether the caller belongs to the project."""
    if principal.project is not None and principal.project != project.id:
        return False
    if principal.service:
        return principal.project == project.id
    return principal.admin or project.role is None or project.role in principal.roles


def may(principal: Principal, project: Project, scope: str) -> bool:
    """Whether the caller may do ``scope`` in the project."""
    return scope in principal.scopes and is_member(principal, project)
