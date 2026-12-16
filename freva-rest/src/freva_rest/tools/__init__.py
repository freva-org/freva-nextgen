"""Freva tools: manifests, parameters and the input a tool's run gets.

A **tool** is what gets registered (a manifest and the code it runs); a
**run** is one execution of a tool. See ``freva/tool-api-design.md``.
"""

from .inputs import (
    InputError,
    dump_config,
    job_input,
    load_config,
    resolve_parameters,
    search_facets,
)
from .manifest import (
    FILE_NAME,
    Manifest,
    ManifestError,
    Parameter,
    coerce_value,
    parse_manifest,
)

__all__ = [
    "FILE_NAME",
    "InputError",
    "Manifest",
    "ManifestError",
    "Parameter",
    "coerce_value",
    "dump_config",
    "job_input",
    "load_config",
    "parse_manifest",
    "resolve_parameters",
    "search_facets",
]
