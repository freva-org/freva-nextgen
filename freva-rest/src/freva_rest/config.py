"""Module for accessing basic server configuration.

The minimal configuration is accessed via environment variables. Entries can
be overridden with a specific toml file holding configurations or environment
variables.
"""

import asyncio
import copy
import logging
import os
import re
from functools import reduce
from pathlib import Path
from socket import gethostname
from typing import (
    Annotated,
    Any,
    ClassVar,
    Dict,
    Generic,
    List,
    Optional,
    Tuple,
    Type,
    TypeVar,
    Union,
    overload,
)

import requests
import tomli
from cachetools import TTLCache
from pydantic import BaseModel, Field
from pymongo import AsyncMongoClient
from pymongo.asynchronous.collection import AsyncCollection

from .logger import logger, logger_file_handle
from .projects.load import Defaults
from .projects.names import Collections
from .search import SearchBackend, make_backend

ConfigItem = Union[str, int, float, None]
BUILTIN_FLAVOURS = ["freva", "cmip6", "cmip5", "cordex", "user"]
SEARCH_CACHE: TTLCache[str, Any] = TTLCache(
    maxsize=1024,
    ttl=600,
)
T = TypeVar("T", str, int)
G = TypeVar("G")


class AsyncTTLCache(Generic[G]):
    """Small async-safe wrapper around a TTL cache."""

    _lock = asyncio.Lock()

    def __init__(self, cache: Optional[TTLCache[str, Any]] = None) -> None:
        self._cache = cache or SEARCH_CACHE

    async def get(self, key: str) -> Optional[G]:
        """Return a cached value if present."""
        async with self._lock:
            value: Optional[G] = self._cache.get(key)

        if value is None:
            return None

        return copy.deepcopy(value)

    async def set(self, key: str, value: G) -> None:
        """Store a value in the cache."""
        async with self._lock:
            self._cache[key] = copy.deepcopy(value)

    async def clear(self) -> None:
        """Clear all cached values."""
        async with self._lock:
            self._cache.clear()


def env_to_int(env_var: str, fallback: int) -> int:
    """Convert a env variable to a dict."""
    var = os.getenv(env_var, "")
    if not var.isdigit():
        return fallback
    return int(var)


def env_to_dict(env_var: str, default_key: str = "") -> Dict[str, List[str]]:
    """Convert env variables to a dict.

    key1:value1,key2:value2,key1:value2 -> {"key1": ["value1", "value2"],
                                            "key2": ["value2"]}
    """
    result: Dict[str, List[str]] = {}
    for kv in os.getenv(env_var, "").split(","):
        key, _, value = kv.partition(":")
        key = key or default_key
        if key and value:
            result.setdefault(key, [])
            if value not in result[key]:
                result[key].append(value)
    return result


@overload
def env_to_list(env_var: str, target_type: Type[int]) -> List[int]: ...


@overload
def env_to_list(env_var: str, target_type: Type[str]) -> List[str]: ...


def env_to_list(env_var: str, target_type: Type[T]) -> List[T]:
    """Convert env variables to a List.

    Converts a comma-separated string from an environment variable into a list
    of the specified type.

    Example:
        key1,key2-> ["key1": "key2"]
    """
    return [
        target_type(k.strip())
        for k in set(os.getenv(env_var, "").split(","))
        if k.strip()
    ]


def _get_in(d: Dict[str, Any], keys: List[str]) -> Any:
    """Descend into nested dicts."""
    return (
        reduce(
            lambda acc, k: acc.get(k, {}) if isinstance(acc, dict) else {},
            keys,
            d,
        )
        or ""
    )


class ServerConfig(BaseModel):
    """Read the basic configuration for the server.

    The configuration can either be set via environment variables or a server
    config file.
    """

    _instance: ClassVar[Optional["ServerConfig"]] = None
    _initialised: ClassVar[bool] = False

    config: Annotated[
        Union[str, Path],
        Field(
            title="API Config",
            description=("Path to a .toml file holding the API configuration"),
        ),
    ] = os.getenv("API_CONFIG", Path(__file__).parent / "api_config.toml")
    proxy: Annotated[
        str,
        Field(
            title="Proxy url",
            description="URL of a proxy that serves this API (if any).",
        ),
    ] = os.getenv("API_PROXY", "")
    debug: Annotated[
        Union[bool, int],
        Field(
            title="Debug mode",
            description="Turn on debug mode",
        ),
    ] = env_to_int("DEBUG", 0)
    mongo_host: Annotated[
        str,
        Field(
            title="MongoDB hostname",
            description="Set the <HOSTNAME>:<PORT> to the MongoDB service.",
        ),
    ] = os.getenv("API_MONGO_HOST", "")
    mongo_user: Annotated[
        str,
        Field(
            title="MongoDB user name.",
            description="The mongoDB user name to log on to the mongoDB.",
        ),
    ] = os.getenv("API_MONGO_USER", "")
    mongo_password: Annotated[
        str,
        Field(
            title="MongoDB password.",
            description="The MongoDb password to log on to the mongoDB.",
        ),
    ] = os.getenv("API_MONGO_PASSWORD", "")
    mongo_db: Annotated[
        str,
        Field(
            title="Mongo database",
            description="Name of the Mongo database that is used.",
        ),
    ] = os.getenv("API_MONGO_DB", "")
    solr_host: Annotated[
        str,
        Field(
            title="Solr hostname",
            description="Set the <HOSTNAME>:<PORT> to the Solr service.",
        ),
    ] = os.getenv("API_SOLR_HOST", "")
    solr_core: Annotated[
        str,
        Field(
            title="Solr core",
            description="Set the name of the core for the search index.",
        ),
    ] = os.getenv("API_SOLR_CORE", "")
    search_backend: Annotated[
        str,
        Field(
            title="Search backend",
            description="Name of the search backend: solr or memory.",
        ),
    ] = os.getenv("API_SEARCH_BACKEND", "")
    admin_role: Annotated[
        str,
        Field(
            title="Admin role",
            description=(
                "Users with this role (OIDC roles claim) are admins of every "
                "project of the deployment."
            ),
        ),
    ] = os.getenv("API_ADMIN_ROLE", "")
    static_url: Annotated[
        str,
        Field(
            title="Static files",
            description=(
                "Base URL of a place (e.g. a CDN) serving the static files of "
                "the API reference page under their generic names; empty: "
                "freva-rest serves them itself."
            ),
        ),
    ] = os.getenv("API_STATIC_URL", "")
    token_max_days: Annotated[
        int,
        Field(
            title="API token lifetime",
            description="The longest a user's API token may live, in days.",
        ),
    ] = env_to_int("API_TOKEN_MAX_DAYS", 0)
    admin_token_max_days: Annotated[
        int,
        Field(
            title="Admin API token lifetime",
            description=(
                "The longest an API token with the admin scope may live, in days."
            ),
        ),
    ] = env_to_int("API_ADMIN_TOKEN_MAX_DAYS", 0)
    service_tokens: Annotated[
        List[str],
        Field(
            title="Service token hashes",
            description=(
                "SHA-256 hashes of read-only service tokens, for a deployment "
                "without projects. Create them with freva-rest-token."
            ),
        ),
    ] = env_to_list("API_SERVICE_TOKENS", str)
    cache_exp: Annotated[
        Optional[int],
        Field(
            title="Cache expiration.",
            description=("The expiration time in sec of the data loading cache."),
        ),
    ] = env_to_int("API_CACHE_EXP", 3600)
    services: Annotated[
        List[str],
        Field(
            title="Services",
            alias="s",
            alias_priority=1,
            description="The services that should be enabled.",
        ),
    ] = env_to_list("API_SERVICES", str)
    redis_host: Annotated[
        str,
        Field(
            title="Redis Host",
            description="Url of the redis cache.",
        ),
    ] = os.getenv("API_REDIS_HOST", "")
    redis_ssl_certfile: Annotated[
        str,
        Field(
            title="Redis cert file.",
            description=("Path to the publiccertfile to makeconnections to thecache"),
        ),
    ] = os.getenv("API_REDIS_SSL_CERTFILE", "")
    redis_ssl_keyfile: Annotated[
        str,
        Field(
            title="Redis key file.",
            description=("Path to the privatkey file to makeconnections to thecache"),
        ),
    ] = os.getenv("API_REDIS_SSL_KEYFILE", "")
    redis_password: Annotated[
        str,
        Field(
            title="Redis password",
            description=("Password for redis connections."),
        ),
    ] = os.getenv("API_REDIS_PASSWORD", "")
    redis_user: Annotated[
        str,
        Field(
            title="Redis username",
            description=("Username for redis connections."),
        ),
    ] = os.getenv("API_REDIS_USER", "")
    oidc_discovery_url: Annotated[
        str,
        Field(
            title="OIDC url",
            description="OpenID connect discovery url.",
        ),
    ] = os.getenv("API_OIDC_DISCOVERY_URL", "")
    oidc_client_id: Annotated[
        str,
        Field(
            title="OIDC client id",
            description="The OIDC client id used for authentication.",
        ),
    ] = os.getenv("API_OIDC_CLIENT_ID", "")
    oidc_client_secret: Annotated[
        str,
        Field(
            title="OIDC client secret",
            description="The OIDC client secret, if any, used for authentication.",
        ),
    ] = os.getenv("API_OIDC_CLIENT_SECRET", "")
    oidc_token_claims: Annotated[
        Optional[Dict[str, List[str]]],
        Field(
            title="Token claim filter.",
            description=(
                "Token claim-based filters in "
                "the format [<key1.key2> <pattern>]. Each filter "
                "matches if the decoded JWT contains the "
                "specified claim (e.g., group, role) and its "
                "value includes the given pattern. Patterns can "
                "be plain substrings or regular expressions."
                "Nested claims are defined by '.' separation."
            ),
        ),
    ] = env_to_dict("API_OIDC_TOKEN_CLAIMS") or None
    oidc_scopes: Annotated[
        str,
        Field(
            title="Scopes",
            description="Specify the access level the application needs to request. ",
        ),
    ] = os.getenv("API_OIDC_SCOPES", "")
    oidc_systemuser_claim: Annotated[
        str,
        Field(
            title="System User Claim",
            description=(
                "JMESPath expression to extract the authoritative local "
                "username from the IDP's `userinfo` response. This "
                "username is used for filesystem permission checks "
                "(e.g. can this user read the requested file?)."
            ),
        ),
    ] = os.getenv("API_OIDC_SYSTEMUSER_CLAIM", "")

    oidc_auth_ports: Annotated[
        List[int],
        Field(
            title="Valid local auth ports.",
            description=(
                "List valid redirect portss that being used for authentication"
                " flow via localhost."
            ),
        ),
    ] = env_to_list("API_OIDC_AUTH_PORTS", int)
    admin_token_claims: Annotated[
        Optional[Union[Dict[str, List[str]], List[str]]],
        Field(
            title="Admin token claim filter.",
            description=(
                "Token claim-based filters for admin users,"
                "defined as regex patterns. Each filter is a "
                "mapping from a nested claim path (e.g., "
                "'resource_access.realm-management.roles' or "
                "'groups') to a list of Python regular expressions."
                " If any regex matches the claim's value, the user "
                "is granted admin. Nested claims are specified by "
                "dot-separated keys."
            ),
        ),
    ] = env_to_dict("API_ADMIN_TOKEN_CLAIMS", default_key="roles") or None
    oidc_trusted_issuers: Annotated[
        Optional[List[str]],
        Field(
            title="Trusted isssuers",
            description=(
                "Proxy URLs of trusted freva instances whose JWTs are accepted."
            ),
        ),
    ] = env_to_list("API_OIDC_TRUSTED_ISSUERS", str) or None
    session_cookie_name: Annotated[
        str,
        Field(
            title="Cookie name",
            description=("Name of the cookie used for storing session information."),
        ),
    ] = os.getenv("API_SESSION_COOKIE_NAME", "")
    jobgate_url: Annotated[
        str,
        Field(
            title="jobgate",
            description=(
                "Base URL of the jobgate that runs the tools' jobs; empty: "
                "tools can be browsed but not run."
            ),
        ),
    ] = os.getenv("API_JOBGATE_URL", "")
    jobgate_caller_token: Annotated[
        str,
        Field(
            title="jobgate caller token",
            description=(
                "freva-rest's caller token for jobgate (jgc_...). A secret: "
                "set it in the environment."
            ),
        ),
    ] = os.getenv("API_JOBGATE_CALLER_TOKEN", "")
    jobgate_token_key: Annotated[
        str,
        Field(
            title="Gateway token key",
            description=(
                "Key that encrypts the users' jobgate tokens in Mongo: 32 "
                "random bytes, base64 (make one with freva-rest-token key). "
                "A secret: set it in the environment."
            ),
        ),
    ] = os.getenv("API_JOBGATE_TOKEN_KEY", "")
    tools_output_dir: Annotated[
        str,
        Field(
            title="Run output directory",
            description=(
                "Where a run writes, on the HPC file system: a template with "
                "{user}, {project}, {tool} and {run}; ~ is the user's home."
            ),
        ),
    ] = os.getenv("API_TOOLS_OUTPUT_DIR", "")
    tools_max_files: Annotated[
        int,
        Field(
            title="Files per search",
            description=(
                "The most files a tool's search may give a run; a larger "
                "result fails at submit."
            ),
        ),
    ] = env_to_int("API_TOOLS_MAX_FILES", 0)
    tools_output_limit: Annotated[
        int,
        Field(
            title="Output per run",
            description="The most output (stdout, stderr) kept of a run, in MB.",
        ),
    ] = env_to_int("API_TOOLS_OUTPUT_LIMIT", 0)

    def __new__(cls, **kwargs: Any) -> "ServerConfig":
        if cls._instance is None or os.getenv("API_TESTS", "0") == "1":
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self, **kwargs: Any) -> None:
        if self.__class__._initialised is False or os.getenv("API_TESTS", "0") == "1":
            super().__init__(**kwargs)
            self.__class__._initialised = True

    def _read_config(self, section: str, key: str) -> Any:
        fallback = self._fallback_config.get(section, {}).get(key, None)
        return self._config.get(section, {}).get(key, fallback)

    def model_post_init(self, __context: Any = None) -> None:
        self._fallback_config: Dict[str, Any] = tomli.loads(
            (Path(__file__).parent / "api_config.toml").read_text()
        )
        self._config: Dict[str, Any] = {}
        api_config = Path(self.config).expanduser().absolute()
        try:
            self._config = tomli.loads(api_config.read_text())
        except Exception as error:
            logger.critical("Failed to load config file: %s", error)
            self._config = self._fallback_config
        self.debug = bool(self.debug)
        self.set_debug(self.debug)
        self._mongo_client: Optional[AsyncMongoClient[Any]] = None
        self._oidc_overview: Optional[Dict[str, Any]] = None
        self.services = self.services or self._read_config("restAPI", "services") or []
        self.session_cookie_name = self.session_cookie_name or self._read_config(
            "oidc",
            "session_cookie_name",
        )
        self.oidc_auth_ports = self.oidc_auth_ports or self._read_config(
            "oidc", "auth_ports"
        )
        self.oidc_token_claims = (
            self.oidc_token_claims or self._read_config("oidc", "token_claims") or {}
        )
        self.proxy = (
            self.proxy
            or self._read_config("restAPI", "proxy")
            or f"http://{gethostname()}"
        )
        self.oidc_discovery_url = self.oidc_discovery_url or self._read_config(
            "oidc", "discovery_url"
        )
        self.oidc_client_secret = self.oidc_client_secret or self._read_config(
            "oidc", "client_secret"
        )
        self.oidc_client_id = self.oidc_client_id or self._read_config(
            "oidc", "client_id"
        )
        self.oidc_scopes = self.oidc_scopes or self._read_config("oidc", "scopes")
        self.oidc_systemuser_claim = self.oidc_systemuser_claim or self._read_config(
            "oidc", "systemuser_claim"
        )
        self.mongo_host = (
            self.mongo_host or self._read_config("mongo_db", "hostname") or "localhost"
        )
        self.mongo_user = self.mongo_user or self._read_config("mongo_db", "user")
        self.mongo_password = self.mongo_password or self._read_config(
            "mongo_db", "password"
        )
        self.mongo_db = self.mongo_db or self._read_config("mongo_db", "name")
        self.solr_host = (
            self.solr_host or self._read_config("solr", "hostname") or "localhost"
        )
        self.solr_core = self.solr_core or self._read_config("solr", "core")
        self.search_backend = (
            self.search_backend or self._read_config("search", "backend") or "solr"
        )
        self.admin_role = (
            self.admin_role or self._read_config("oidc", "admin_role") or "freva.admin"
        )
        self.static_url = self.static_url or str(
            self._read_config("restAPI", "static_url") or ""
        )
        self.token_max_days = self.token_max_days or int(
            self._read_config("restAPI", "token_max_days")
        )
        self.admin_token_max_days = self.admin_token_max_days or int(
            self._read_config("restAPI", "admin_token_max_days")
        )
        self.service_tokens = list(
            self.service_tokens or self._read_config("restAPI", "service_tokens") or []
        )
        self.redis_user = self.redis_user or self._read_config("cache", "user")
        self.redis_password = self.redis_password or self._read_config(
            "cache", "password"
        )
        self.cache_exp = self.cache_exp or self._read_config("cache", "exp")
        self.redis_ssl_keyfile = self.redis_ssl_keyfile or self._read_config(
            "cache", "key_file"
        )
        self.redis_ssl_certfile = self.redis_ssl_certfile or self._read_config(
            "cache", "cert_file"
        )
        self.redis_host = (
            self.redis_host or self._read_config("cache", "hostname") or "localhost"
        )
        self.admin_token_claims = (
            self.admin_token_claims or self._read_config("oidc", "admin_token_claims")
        ) or {}
        _trusted_issuers = []
        for iss in (
            self.oidc_trusted_issuers
            or self._read_config("oidc", "trusted_issuers")
            or []
        ):
            scheme, _, uri = iss.partition("://")
            scheme = scheme or "https"
            _trusted_issuers.append(f"{scheme}://{uri}")
        self.oidc_trusted_issuers = _trusted_issuers
        self.jobgate_url = (
            self.jobgate_url or str(self._read_config("tools", "jobgate_url") or "")
        ).rstrip("/")
        self.tools_output_dir = self.tools_output_dir or str(
            self._read_config("tools", "output_dir")
        )
        self.tools_max_files = self.tools_max_files or int(
            self._read_config("tools", "max_files")
        )
        self.tools_output_limit = self.tools_output_limit or int(
            self._read_config("tools", "output_limit")
        )
        self._solr_fields = self._get_solr_fields()

    @staticmethod
    def get_url(url: str, default_port: Union[str, int]) -> str:
        """Parse the url by constructing: <scheme>://<host>:<port>"""
        # Remove netloc, host from <scheme>://<host>:<port>
        port = url.split("://", 1)[-1].partition(":")[-1]
        if port:
            # The url has already a port
            return url
        return f"{url}:{default_port}"
        # If the original url has already a port in the suffix remove it

    @property
    def redis_url(self) -> str:
        """Construct the url to the redis service."""
        url = self.get_url(self.redis_host, self._read_config("cache", "port"))
        return url.split("://")[-1].partition(":")[0]

    @property
    def redis_port(self) -> int:
        """Get the port the redis host is listining on."""
        url = self.get_url(self.redis_host, self._read_config("cache", "port"))
        return int(url.split("://")[-1].partition(":")[-1])

    @property
    def mongo_client(self) -> AsyncMongoClient[Any]:
        """Create an async connection client to the mongodb."""
        if self._mongo_client is None:
            self._mongo_client = AsyncMongoClient(
                self.mongo_url, serverSelectionTimeoutMS=5000
            )
        return self._mongo_client

    @property
    def mongo_collection_share_key(self) -> AsyncCollection[Any]:
        """Define the mongoDB collection zarr shared keys."""
        return self.mongo_client[self.mongo_db]["zarr_shared_keys"]

    @property
    def mongo_collection_api_tokens(self) -> AsyncCollection[Any]:
        """API tokens, shared by all projects."""
        return self.mongo_client[self.mongo_db]["api_tokens"]

    @property
    def mongo_collection_flavours(self) -> AsyncCollection[Any]:
        """Define the mongoDB collection for custom flavours."""
        return self.mongo_client[self.mongo_db]["custom_flavours"]

    def is_admin_user(self, current_user: BaseModel) -> bool:
        """
        Return True if any (claim-path -> regex) in `admin_token_claims`
        matches any value in the current_user's decoded JWT claims.
        """
        claims = current_user.model_dump()
        flat_roles = (
            (claims.get("model_extra") or {}).get("roles") or claims.get("roles") or []
        )
        claim_ck = self.admin_token_claims or {}
        adm_claims: Dict[str, List[str]] = (
            claim_ck if isinstance(claim_ck, dict) else {"roles": claim_ck}
        )
        for path, patterns in adm_claims.items():
            # Try dotted path first
            values = _get_in(claims, path.split(".")) or flat_roles
            values = [values] if not isinstance(values, list) else values
            # Fall back to flat roles list
            if any(
                re.search(pat, val)
                for val in values
                if isinstance(val, str)
                for pat in patterns
            ):
                return True
        return False

    def reload(self) -> None:
        """Reload the configuration."""
        self.model_post_init()

    @property
    def oidc_overview(self) -> Dict[str, Any]:
        """Query the url overview from OIDC Service."""
        if self._oidc_overview is None:  # pragma: no cover
            res = requests.get(self.oidc_discovery_url, verify=False, timeout=3)
            res.raise_for_status()
            self._oidc_overview = res.json()
        return self._oidc_overview

    @property
    def mongo_url(self) -> str:
        """Get the url to the mongodb."""
        return self.mongo_url_for(self.mongo_user, self.mongo_password)

    def mongo_url_for(self, user: str, password: str) -> str:
        """The url to the mongodb, logging on as ``user``."""
        url = self.get_url(
            self.mongo_host, self._read_config("mongo_db", "port")
        ).removeprefix("mongodb://")
        user_prefix = ""
        if user:
            user_prefix = f"{user}@"
            if password:
                user_prefix = f"{user}:{password}@"
        return f"mongodb://{user_prefix}{url}"

    def project_defaults(self) -> Defaults:
        """The settings every project starts from, and the whole
        configuration of a deployment without projects."""
        return Defaults(
            solr_core=self.solr_core or "files",
            mongo_db=self.mongo_db,
            services=tuple(self.services or ()),
            search_backend=self.search_backend,
            mongo_user=self.mongo_user,
            mongo_password=self.mongo_password,
            url=self.proxy,
            service_tokens=tuple(self.service_tokens),
        )

    @property
    def log_level(self) -> int:
        """Get the name of the current logger level."""
        return logger.getEffectiveLevel()

    @staticmethod
    def set_debug(debug: bool) -> None:
        """Set the logger levels to debug."""
        if debug:
            level = logging.DEBUG
        else:
            level = logging.INFO
        logger.setLevel(level)
        logger_file_handle.setLevel(level)

    @property
    def solr_fields(self) -> List[str]:
        """Get all relevant solr facet fields."""
        self._solr_fields = self._solr_fields or self._get_solr_fields()
        return self._solr_fields

    @property
    def solr_cores(self) -> Tuple[str, str]:
        """Get the names of the solr core."""
        return self.solr_core, "latest"

    @property
    def solr_url(self) -> str:
        """Construct the url to the solr server."""
        solr_port = str(self._read_config("solr", "port"))
        url = self.get_url(self.solr_host, solr_port)
        _, split, _ = url.partition("://")
        if not split:
            return f"http://{url}"
        return url

    def search(self) -> SearchBackend:
        """The search backend for the configured index.

        Made on every call, it is a light object; the settings it reads can
        change at runtime (tests do that).
        """
        return make_backend(
            self.search_backend,
            self.solr_url,
            Collections(files=self.solr_cores[0], latest=self.solr_cores[1]),
        )

    def _get_solr_fields(self) -> List[str]:
        return self.search().list_fields()
