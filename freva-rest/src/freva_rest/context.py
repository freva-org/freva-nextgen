"""The project a request is for, and who is asking.

Every data endpoint depends on :func:`read_access` or :func:`write_access`:

1. :func:`project_context` picks the project from the request's Host
   header. Without projects (single-project mode) every request gets the
   one implicit project, built from the server configuration.
2. :func:`authenticate` identifies the caller: an OIDC user (a broker
   token) or a service token (``frv_...``). There is no anonymous access.
3. The access rules of :mod:`freva_rest.projects.access` decide.

The :class:`ProjectContext` replaces the global server configuration for
everything that belongs to a project: its search backend, facet fields,
Mongo database and public URL. Deployment wide things (OIDC, Redis, the
shared Mongo database with flavours and token-broker sessions) stay in
:class:`~freva_rest.config.ServerConfig`.
"""

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Dict, List, Literal, Optional

from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from py_oidc_auth.schema import IDToken
from py_oidc_auth.utils import get_username
from pymongo import AsyncMongoClient
from pymongo.asynchronous.collection import AsyncCollection
from pymongo.asynchronous.database import AsyncDatabase

from .api_tokens.rules import is_api_token
from .api_tokens.rules import token_id as api_token_id
from .api_tokens.store import TokenStore
from .auth import auth, get_system_username
from .config import ServerConfig
from .logger import logger
from .projects import (
    MongoCollections,
    Project,
    Registry,
    UnknownHost,
    build_registry,
    load_registry,
)
from .projects.access import (
    SEARCH,
    Principal,
    is_admin,
    is_service_token,
    login_scopes,
    may,
    service_principal,
)
from .rest import server_config
from .search import SearchBackend, make_backend

_registry: Optional[Registry] = None
_fields: Dict[str, List[str]] = {}
_mongo_clients: Dict[str, AsyncMongoClient[Any]] = {}


def registry() -> Registry:
    """The project registry, read from the environment on first use."""
    global _registry
    if _registry is None:
        _registry = load_registry(server_config.project_defaults())
    return _registry


def set_registry(value: Optional[Registry]) -> None:
    """Replace the registry (tests); ``None`` reads it again on next use."""
    global _registry
    _registry = value


@dataclass(frozen=True)
class ProjectContext:
    """What a request may use of its project."""

    project: Project
    config: ServerConfig

    @property
    def proxy(self) -> str:
        """Public base URL, for the links the API hands out."""
        return self.project.url or self.config.proxy

    @property
    def services(self) -> List[str]:
        """The enabled services."""
        return list(self.project.services)

    def search(self) -> SearchBackend:
        """The search backend of the project."""
        return make_backend(
            self.project.search.backend,
            self.project.search.url or self.config.solr_url,
            self.project.names.collections,
        )

    @property
    def solr_fields(self) -> List[str]:
        """The facet fields of the project's search index."""
        if self.project.any_host:
            return self.config.solr_fields
        backend = self.search()
        fields = _fields.get(backend.cache_key)
        if not fields:
            fields = backend.list_fields()
            if fields:  # an unreachable backend is asked again next time
                _fields[backend.cache_key] = fields
        return fields

    @property
    def mongo_db(self) -> AsyncDatabase[Any]:
        """The project's own Mongo database."""
        mongo = self.project.mongo
        if self.project.any_host or not mongo.user:
            client = self.config.mongo_client
        else:
            url = self.config.mongo_url_for(mongo.user, mongo.password)
            if url not in _mongo_clients:
                _mongo_clients[url] = AsyncMongoClient(
                    url, serverSelectionTimeoutMS=5000
                )
            client = _mongo_clients[url]
        return client[self.project.names.mongo_db]

    @property
    def mongo_collection_search(self) -> AsyncCollection[Any]:
        """Search statistics of the project."""
        return self.mongo_db[MongoCollections.SEARCH_QUERIES]

    @property
    def mongo_collection_userdata(self) -> AsyncCollection[Any]:
        """User data of the project."""
        return self.mongo_db[MongoCollections.USER_DATA]

    @property
    def mongo_collection_flavours(self) -> AsyncCollection[Any]:
        """Flavours are shared by the whole deployment."""
        return self.config.mongo_collection_flavours


def context_for(project: Project) -> ProjectContext:
    """The context of a project, outside of a request."""
    return ProjectContext(project, server_config)


def projects() -> List[ProjectContext]:
    """The contexts of all projects."""
    reg = registry()
    if reg.single_project:
        return [context_for(_single_project())]
    return [context_for(p) for p in reg.projects]


def _single_project() -> Project:
    # Built on every request: the settings it is made of can change at
    # runtime (the tests do that), and building it is cheap.
    return build_registry({}, {}, server_config.project_defaults()).projects[0]


async def project_context(request: Request) -> ProjectContext:
    """The project the request is for, by its Host header."""
    reg = registry()
    if reg.single_project:
        return context_for(_single_project())
    try:
        project = reg.by_host(request.headers.get("host", ""))
    except UnknownHost as error:
        logger.warning("Request for an unknown host: %s", error)
        raise HTTPException(
            status_code=400, detail="No project is served under this host."
        ) from None
    return context_for(project)


Via = Literal["oidc", "api", "service"]


@dataclass(frozen=True)
class Access:
    """A request's project, caller and the caller's rights."""

    ctx: ProjectContext
    principal: Principal
    token: Optional[IDToken] = None
    """The OIDC token of a user who logged in; ``None`` for other tokens."""

    via: Via = "oidc"
    """How the caller authenticated: OIDC login, API token, service token."""

    system_user: str = ""
    """The system account of an API token's owner (logins look it up)."""

    credential: str = ""
    """A login's own token (the broker's), to get the user's token of the
    identity provider with; empty for other tokens."""

    host: str = ""
    """The request's Host header."""

    @property
    def admin(self) -> bool:
        """Admin of every project."""
        return self.principal.admin

    @property
    def preferred_username(self) -> str:
        """The ``preferred_username`` of a user's token."""
        if self.token is not None and self.token.preferred_username:
            return self.token.preferred_username
        return self.username

    @property
    def username(self) -> str:
        """The user name, ``global`` for a service (as for anonymous
        requests before every request needed a login)."""
        return "global" if self.principal.service else self.principal.name

    async def system_username(self) -> str:
        """The caller's system account, for file permission checks."""
        if self.token is not None:
            return await get_system_username(self.token)
        return self.system_user


_bearer = HTTPBearer(auto_error=False, description="OIDC, API or service token")


def _unauthenticated(detail: str) -> HTTPException:
    return HTTPException(
        status_code=401, detail=detail, headers={"WWW-Authenticate": "Bearer"}
    )


def token_store() -> TokenStore:
    """The API tokens of the deployment."""
    return TokenStore(server_config.mongo_collection_api_tokens)


async def _api_token(ctx: ProjectContext, raw: str) -> Access:
    token_id = api_token_id(raw)
    record = await token_store().get(token_id) if token_id else None
    if (
        record is None
        or not record.matches(raw)
        or record.expired(datetime.now(timezone.utc))
    ):
        raise _unauthenticated("Invalid or expired API token.")
    if record.project != ctx.project.id:
        raise _unauthenticated("This API token belongs to another project.")
    return Access(ctx, record.principal(), via="api", system_user=record.system_user)


async def authenticate(
    request: Request,
    ctx: ProjectContext = Depends(project_context),
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(_bearer),
) -> Access:
    """Identify the caller; there is no anonymous access."""
    if credentials is None or not credentials.credentials:
        raise _unauthenticated("Authentication required.")
    raw = credentials.credentials
    if is_api_token(raw):
        return await _api_token(ctx, raw)
    if is_service_token(raw):
        service = service_principal(ctx.project, raw)
        if service is None:
            raise _unauthenticated("Invalid service token.")
        return Access(ctx, service, via="service")
    verify = auth.required().dependency
    token: IDToken = await verify(credentials)
    name = await get_username(token, dict(request.headers), auth.config)
    roles = frozenset(token.flattened_roles)
    admin = is_admin(roles, ctx.config.admin_role) or ctx.config.is_admin_user(token)
    principal = Principal(name or "global", roles, scopes=login_scopes(admin))
    return Access(
        ctx,
        principal,
        token,
        credential=raw,
        host=request.headers.get("host", ""),
    )


def require(scope: str) -> Callable[..., Awaitable[Access]]:
    """A dependency: the caller may do ``scope`` in the request's project."""

    async def dependency(access: Access = Depends(authenticate)) -> Access:
        principal = access.principal
        if scope not in principal.scopes:
            detail = (
                "Service tokens can only search."
                if principal.service
                else f"The token lacks the scope {scope!r}."
            )
            raise HTTPException(status_code=403, detail=detail)
        if not may(principal, access.ctx.project, scope):
            raise HTTPException(status_code=403, detail="No access to this project.")
        return access

    return dependency


read_access = require(SEARCH)
"""The caller may search the project."""


async def login_access(access: Access = Depends(read_access)) -> Access:
    """A user who logged in through OIDC (not with a token)."""
    if access.via != "oidc":
        raise HTTPException(status_code=403, detail="This needs a login, not a token.")
    return access
