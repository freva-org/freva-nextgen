"""The naming contract: every storage name of a project derives from its ID.

This module is the only place the naming rules live. Everything here is a
pure function of a validated project ID, so names can never contain
anything a request sent: requests only select a project from the registry.

The ID rule, ``^[a-z][a-z0-9]{1,30}$`` (no hyphens, no underscores), makes
an ID valid at once as a DNS label, a Solr collection, a Mongo database, an
unquoted Postgres identifier and part of an environment variable name. It
also keeps ``_`` free as the separator in derived names: ``xces_files`` can
only be project ``xces``.
"""

import re
from dataclasses import dataclass
from typing import Final, Optional

PROJECT_ID_PATTERN: Final = re.compile(r"[a-z][a-z0-9]{1,30}")
"""What a project ID (and a shared collection name) may look like."""

SHARED_PREFIX: Final = "shared"
"""Prefix of the shared collections; reserved, not a valid project ID."""

RESERVED_IDS: Final = frozenset({SHARED_PREFIX})


class MongoCollections:
    """The collection names inside a project's Mongo database.

    They are the same for every project, and the same as before projects
    existed: only the database name changes per project.
    """

    SEARCH_QUERIES: Final = "search_queries"
    ZARR_SHARED_KEYS: Final = "zarr_shared_keys"
    USER_DATA: Final = "user_data"
    CUSTOM_FLAVOURS: Final = "custom_flavours"
    RUNS: Final = "runs"
    PLUGINS: Final = "plugins"


class InvalidProjectId(ValueError):
    """A project ID or shared collection name breaks the naming rule."""


@dataclass(frozen=True)
class Collections:
    """The two search collections (Solr: collections or aliases) of an owner."""

    files: str
    """Every version of every file."""

    latest: str
    """Only the latest version of each dataset."""


@dataclass(frozen=True)
class ProjectNames:
    """All storage names of one project."""

    id: str
    collections: Collections
    mongo_db: str
    web_db: Optional[str]
    """Postgres database of freva-web's Django tables; ``None`` when it is
    configured elsewhere (single-project mode)."""


def validate_id(value: str, what: str = "project ID") -> str:
    """Return ``value`` if it is a valid ID, otherwise raise.

    Parameters
    ----------
    value:
        The ID to check.
    what:
        What the value is, for the error message.

    Raises
    ------
    InvalidProjectId
        If ``value`` breaks the rule or is reserved.
    """
    if not PROJECT_ID_PATTERN.fullmatch(value):
        raise InvalidProjectId(
            f"{what} {value!r} is invalid: it must match "
            f"{PROJECT_ID_PATTERN.pattern} (lower-case letters and digits, "
            "starting with a letter, 2 to 31 characters)"
        )
    if value in RESERVED_IDS:
        raise InvalidProjectId(f"{what} {value!r} is reserved")
    return value


def project_names(project_id: str) -> ProjectNames:
    """Derive all storage names of a project from its ID."""
    validate_id(project_id)
    return ProjectNames(
        id=project_id,
        collections=Collections(
            files=f"{project_id}_files", latest=f"{project_id}_latest"
        ),
        mongo_db=f"freva_{project_id}",
        web_db=f"freva_web_{project_id}",
    )


def shared_collections(name: str) -> Collections:
    """The collections of a shared index, e.g. ``shared_cmip6_files``."""
    validate_id(name, what="shared collection name")
    return Collections(
        files=f"{SHARED_PREFIX}_{name}_files",
        latest=f"{SHARED_PREFIX}_{name}_latest",
    )
