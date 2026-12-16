"""From what a user gives to what a tool gets.

1. :func:`resolve_parameters`: the user's values (from the API, a config
   file or the command line) checked against the manifest, with defaults.
2. :func:`search_facets`: the searches of the ``databrowser`` parameters,
   as the databrowser's facets (``{"variable": ["tas"], ...}``); freva-rest
   runs them when a run is submitted.
3. :func:`job_input`: the JSON the tool's command gets, with the values and
   the files the searches found.

:func:`dump_config` and :func:`load_config` read and write the values as
a TOML config file (freva-legacy's ``--save-config``).

All pure: no search, no files, no database.
"""

import json
import math
import tomllib
from typing import Any, Dict, List, Mapping, Optional, Sequence

from .manifest import Manifest, coerce_value

__all__ = [
    "InputError",
    "dump_config",
    "job_input",
    "load_config",
    "resolve_parameters",
    "search_facets",
]


class InputError(ValueError):
    """Values that don't fit a tool; ``problems`` lists every one."""

    def __init__(self, tool: str, problems: Sequence[str]) -> None:
        self.tool = tool
        self.problems = list(problems)
        lines = "\n".join(f"  - {problem}" for problem in self.problems)
        super().__init__(f"Parameters of {tool}:\n{lines}")


def resolve_parameters(manifest: Manifest, given: Mapping[str, Any]) -> Dict[str, Any]:
    """Check the user's values; add the defaults.

    Every parameter of the manifest is in the result, in the manifest's
    order: its value, its default, or ``None``. ``None`` given for a
    parameter means "not given".

    :raises InputError: unknown parameters, missing mandatory ones, values
        of the wrong type or outside the choices; all of them at once.
    """
    problems: List[str] = []
    unknown = sorted(set(given) - set(manifest.parameters))
    if unknown:
        known = ", ".join(manifest.parameters) or "none"
        problems.append(f"unknown: {', '.join(unknown)} (known: {known})")
    values: Dict[str, Any] = {}
    for name, parameter in manifest.parameters.items():
        value = given.get(name)
        if value is None or value == []:
            if parameter.mandatory:
                problems.append(f"{name}: mandatory, but not given")
            values[name] = parameter.default
            continue
        try:
            values[name] = coerce_value(parameter, value)
        except ValueError as error:
            problems.append(f"{name}: {error}")
    if problems:
        raise InputError(manifest.name, problems)
    return values


def search_facets(
    manifest: Manifest, values: Mapping[str, Any]
) -> Dict[str, Dict[str, List[str]]]:
    """The searches to run: ``search_result`` -> the databrowser's facets.

    Each search combines its parameters' values and constraints. A search
    whose parameters all have no value isn't run (it isn't in the result):
    its files are an empty list, rather than everything the constraints
    alone would match.

    :param values: As :func:`resolve_parameters` returns them.
    """
    searches: Dict[str, Dict[str, List[str]]] = {}
    for result, members in manifest.searches().items():
        facets: Dict[str, List[str]] = {}
        for name, parameter in members.items():
            value = values.get(name)
            if value is None or value == []:
                continue
            items = value if isinstance(value, list) else [value]
            facets[parameter.facet(name)] = [str(item) for item in items]
        if not facets:
            continue
        for parameter in members.values():
            for key, fixed in parameter.constraints().items():
                facets.setdefault(key, list(fixed))
        searches[result] = facets
    return searches


def job_input(
    manifest: Manifest,
    run_id: str,
    output_dir: str,
    values: Mapping[str, Any],
    files: Mapping[str, Sequence[str]],
) -> Dict[str, Any]:
    """The JSON a tool's command gets.

    .. code-block:: json

        {"tool": {"name": "animator", "version": "1.2.0"},
         "run": "<run id>",
         "output_dir": "/work/.../<run id>",
         "parameters": {"variable": ["tas"], "fps": 10,
                        "input_files": ["/work/.../tas_....nc"]}}

    :param values: As :func:`resolve_parameters` returns them.
    :param files: The files each search found, by ``search_result``;
        searches that weren't run may be left out (empty list).
    :raises ValueError: for files of a search the manifest doesn't have.
    """
    searches = manifest.searches()
    unknown = sorted(set(files) - set(searches))
    if unknown:
        raise ValueError(f"No such search in {manifest.name}: {', '.join(unknown)}")
    parameters: Dict[str, Any] = dict(values)
    for result in searches:
        parameters[result] = list(files.get(result, ()))
    return {
        "tool": {"name": manifest.name, "version": manifest.version},
        "run": run_id,
        "output_dir": output_dir,
        "parameters": parameters,
    }


# ---------------------------------------------------------------------------
# Config files
# ---------------------------------------------------------------------------


def _toml_value(value: Any) -> str:
    """A TOML literal for what :func:`resolve_parameters` returns."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if math.isnan(value):
            return "nan"
        if math.isinf(value):
            return "inf" if value > 0 else "-inf"
        return repr(value)
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(_toml_value(item) for item in value) + "]"
    raise TypeError(f"Can't write {value!r} to TOML")


def _comment(text: str) -> List[str]:
    return [f"# {line}".rstrip() for line in text.strip().splitlines()]


def dump_config(manifest: Manifest, values: Optional[Mapping[str, Any]] = None) -> str:
    """The values as a TOML config file, with each parameter's help.

    Parameters without a value are written commented out. Read back with
    :func:`load_config`.

    :param values: As :func:`resolve_parameters` returns them; ``None``: the
        defaults.
    """
    values = values if values is not None else resolve_parameters(manifest, {})
    lines = _comment(f"{manifest.name} {manifest.version}: {manifest.summary}")
    lines += ["", "[parameters]"]
    for name, parameter in manifest.parameters.items():
        lines.append("")
        info = parameter.help or parameter.title or ""
        if info:
            lines += _comment(info)
        kind = parameter.type + (", several" if parameter.multiple else "")
        if parameter.mandatory:
            kind += ", mandatory"
        if parameter.choices is not None:
            kind += ", one of " + ", ".join(_toml_value(c) for c in parameter.choices)
        lines.append(f"# ({kind})")
        value = values.get(name)
        if value is None:
            lines.append(f"# {name} =")
        else:
            lines.append(f"{name} = {_toml_value(value)}")
    return "\n".join(lines) + "\n"


def load_config(text: str) -> Dict[str, Any]:
    """The values of a config file (``[parameters]`` or top level).

    Check them with :func:`resolve_parameters`.

    :raises ValueError: if the text isn't valid TOML.
    """
    try:
        data = tomllib.loads(text)
    except tomllib.TOMLDecodeError as error:
        raise ValueError(f"The config file is not valid TOML: {error}") from None
    table = data.get("parameters", data)
    if not isinstance(table, dict):
        raise ValueError("[parameters] must be a table")
    return dict(table)
