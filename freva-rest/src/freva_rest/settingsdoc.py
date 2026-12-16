"""The settings reference: every setting of freva-rest, from the code.

A setting of :class:`freva_rest.config.ServerConfig` has three names: the
field, its environment variable (the default reads it) and its key in the
TOML file (``model_post_init`` reads it). The last two live in the code,
not in the field's metadata, so they are read from ``config.py``'s syntax
tree; the page can't drift from what freva-rest actually reads.

``freva-rest-docs settings <file>`` writes the page (the docs build does).
"""

import ast
import inspect
from dataclasses import dataclass
from pathlib import Path
from types import UnionType
from typing import Any, Dict, List, Optional, Tuple, Union, get_args, get_origin

from . import config
from .projects import load

#: Settings that aren't for admins (the config file's own path is).
_SKIPPED = frozenset({"debug"})


@dataclass(frozen=True)
class Setting:
    """One setting of freva-rest."""

    name: str
    title: str
    description: str
    type: str
    env: str
    """Its environment variable, empty if none."""
    toml: str
    """Its TOML key as ``section.key``, empty if none."""


def _call_name(node: ast.expr) -> str:
    if isinstance(node, ast.Attribute):
        return node.attr
    if isinstance(node, ast.Name):
        return node.id
    return ""


def env_names(tree: ast.Module, cls: str = "ServerConfig") -> Dict[str, str]:
    """The environment variable each field's default reads.

    Defaults look like ``os.getenv("API_X", ...)``, ``env_to_int("API_X",
    ...)`` or ``env_to_dict("API_X") or None``: the first string argument
    of the first call.
    """
    found: Dict[str, str] = {}
    for node in ast.walk(tree):
        if not (isinstance(node, ast.ClassDef) and node.name == cls):
            continue
        for item in node.body:
            if not (
                isinstance(item, ast.AnnAssign)
                and isinstance(item.target, ast.Name)
                and item.value is not None
            ):
                continue
            for call in ast.walk(item.value):
                if (
                    isinstance(call, ast.Call)
                    and call.args
                    and isinstance(call.args[0], ast.Constant)
                    and isinstance(call.args[0].value, str)
                    and _call_name(call.func)
                    in {"getenv", "env_to_int", "env_to_list", "env_to_dict"}
                ):
                    found[item.target.id] = call.args[0].value
                    break
    return found


def toml_keys(
    tree: ast.Module, fields: Tuple[str, ...] = (), method: str = "model_post_init"
) -> Dict[str, str]:
    """The TOML key each field falls back to in ``model_post_init``.

    Assignments look like ``self.x = self.x or self._read_config("sec",
    "key") ...``: the first ``_read_config`` call on the right. A key
    read another way is matched to one of *fields* by name.
    """
    found: Dict[str, str] = {}
    loose: List[Tuple[str, str]] = []
    for node in ast.walk(tree):
        if not (isinstance(node, ast.FunctionDef) and node.name == method):
            continue
        for call in ast.walk(node):
            if (
                isinstance(call, ast.Call)
                and _call_name(call.func) == "_read_config"
                and len(call.args) == 2
                and all(isinstance(a, ast.Constant) for a in call.args)
            ):
                section, key = (a.value for a in call.args)  # type: ignore[attr-defined]
                loose.append((str(section), str(key)))
        for item in ast.walk(node):
            if not isinstance(item, ast.Assign) or len(item.targets) != 1:
                continue
            target = item.targets[0]
            if not (
                isinstance(target, ast.Attribute)
                and isinstance(target.value, ast.Name)
                and target.value.id == "self"
            ):
                continue
            for call in ast.walk(item.value):
                if (
                    isinstance(call, ast.Call)
                    and _call_name(call.func) == "_read_config"
                    and len(call.args) == 2
                    and all(isinstance(a, ast.Constant) for a in call.args)
                ):
                    section, key = (a.value for a in call.args)  # type: ignore[attr-defined]
                    found.setdefault(target.attr, f"{section}.{key}")
                    break
    # Read without an assignment of their own (through a loop, say): the
    # key is the field's name or its end (oidc_trusted_issuers).
    for section, key in loose:
        for field in fields:
            if field not in found and (field == key or field.endswith(f"_{key}")):
                found[field] = f"{section}.{key}"
    return found


_NAMES = {str: "string", int: "integer", float: "number", bool: "boolean", Path: "path"}


def _type_name(annotation: Any) -> str:
    """A type for people: ``list of string``, ``string or path``."""
    origin, args = get_origin(annotation), get_args(annotation)
    if origin in (Union, UnionType):
        kinds = [_type_name(a) for a in args if a is not type(None)]
        return " or ".join(kinds)
    if origin in (list, List):
        return f"list of {_type_name(args[0])}"
    if origin in (dict, Dict):
        return f"map of {_type_name(args[1])}"
    return _NAMES.get(annotation, getattr(annotation, "__name__", str(annotation)))


def settings(source: Optional[str] = None) -> List[Setting]:
    """Every setting, in the order ``ServerConfig`` declares them."""
    tree = ast.parse(source if source is not None else inspect.getsource(config))
    names = tuple(config.ServerConfig.model_fields)
    envs, keys = env_names(tree), toml_keys(tree, names)
    found = []
    for name, field in config.ServerConfig.model_fields.items():
        if name in _SKIPPED:
            continue
        found.append(
            Setting(
                name=name,
                title=(field.title or name).rstrip("."),
                description=" ".join((field.description or "").split()),
                type=_type_name(field.annotation),
                env=envs.get(name, ""),
                toml=keys.get(name, ""),
            )
        )
    return found


def _projects_block() -> Tuple[str, ...]:
    """The project variables, as ``projects/load.py`` documents them."""
    doc = inspect.getdoc(load) or ""
    start = doc.find("The variables use")
    end = doc.find(":func:")
    return tuple(doc[start : end if end > 0 else None].strip().splitlines())


def reference_markdown() -> str:
    """The settings reference page, Markdown for the docs."""
    lines = [
        "# Settings reference",
        "",
        "<!-- Written by `freva-rest-docs settings` before every docs build. -->",
        "",
        "freva-rest reads each setting from its environment variable, else",
        "from the TOML file (`API_CONFIG`, default: the one shipped with",
        "freva-rest, shown [at the end](#the-default-file)). Secrets belong",
        "in the environment, never in a file that is checked in.",
        "",
        "## Server",
        "",
        "| Setting | Environment | TOML | Type | What it does |",
        "|---|---|---|---|---|",
    ]
    for item in settings():
        env = f"`{item.env}`" if item.env else ""
        toml = f"`{item.toml}`" if item.toml else ""
        what = item.description or item.title
        lines.append(
            f"| {item.title} | {env} | {toml} | {item.type} | "
            f"{what.replace('|', chr(92) + '|')} |"
        )
    lines += [
        "",
        "## Projects",
        "",
        "A deployment serving several projects ([tenancy]"
        "(../rest-api/auth.md)) adds these; a project file is a TOML file",
        "with the same keys in lower case.",
        "",
        "```text",
        *_projects_block(),
        "```",
        "",
        "## The default file",
        "",
        "```toml",
        '--8<-- "freva-rest/src/freva_rest/api_config.toml"',
        "```",
    ]
    return "\n".join(lines) + "\n"


def write(target: Path) -> Path:
    """Write the page to *target*."""
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(reference_markdown(), encoding="utf-8")
    return target
