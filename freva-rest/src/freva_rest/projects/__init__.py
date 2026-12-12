"""Projects (tenants): one freva-rest serving several projects.

A project is an entry in a registry built at startup from project files and
environment variables; every storage name of a project derives from its ID
(see :mod:`.names`). Without any project, the registry holds one implicit
project built from the settings that existed before projects, so a
single-project deployment keeps working unchanged.

The design: ``freva/tenancy-design.md``.
"""

from .load import (
    Defaults,
    ProjectConfigError,
    ProjectFile,
    build_registry,
    load_registry,
    parse_project_file,
)
from .model import (
    MongoSettings,
    OidcClient,
    Project,
    Registry,
    SearchSettings,
    UnknownHost,
    normalise_host,
)
from .names import (
    Collections,
    InvalidProjectId,
    MongoCollections,
    ProjectNames,
    project_names,
    shared_collections,
    validate_id,
)

__all__ = [
    "Collections",
    "Defaults",
    "InvalidProjectId",
    "MongoCollections",
    "MongoSettings",
    "OidcClient",
    "Project",
    "ProjectConfigError",
    "ProjectFile",
    "ProjectNames",
    "Registry",
    "SearchSettings",
    "UnknownHost",
    "build_registry",
    "load_registry",
    "normalise_host",
    "parse_project_file",
    "project_names",
    "shared_collections",
    "validate_id",
]
