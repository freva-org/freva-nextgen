"""Freva tools: the manifest, the job input, and running a tool.

A **tool** is an analysis described by a manifest (``freva-tool.toml``, or
``[tool.freva.tool]`` in a ``pyproject.toml``); a **run** is one execution
of it. This package is what a Freva server, the client and a tool's own
tests share: no server, no client needed.

- :mod:`.manifest`: the manifest's model and rules; :func:`resolve` for an
  installed tool.
- :mod:`.inputs`: parameters to the job input; config files.
- :mod:`.runtime`: a tool's command, environment and results.
- :mod:`.local`: ``freva-tool check`` and ``freva-tool try``.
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
    is_resolved,
    parse_manifest,
    resolve,
)

__version__ = "2612.0.0"
__all__ = [
    "FILE_NAME",
    "InputError",
    "Manifest",
    "ManifestError",
    "Parameter",
    "__version__",
    "coerce_value",
    "dump_config",
    "is_resolved",
    "job_input",
    "load_config",
    "parse_manifest",
    "resolve",
    "resolve_parameters",
    "search_facets",
]
