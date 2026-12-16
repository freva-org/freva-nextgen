"""The manifest of a Freva tool: what it is, how it runs, what it takes.

A tool is described in a ``freva-tool.toml``, or with the same keys under
``[tool.freva.tool]`` of a ``pyproject.toml``:

.. code-block:: toml

    name = "animator"
    version = "1.2.0"
    summary = "Makes an animation of a variable over time."
    authors = ["Jane Doe <jane@example.org>"]

    [run]
    command = ["python", "src/animate.py"]   # runs in the tool's directory
    environment = { pixi = "default" }        # from the tool's pixi.toml

    [parameters.variable]
    type = "databrowser"
    search_result = "input_files"
    multiple = true
    default = ["tas"]

    [parameters.fps]
    type = "integer"
    default = 10

The command gets the path of the job input, a JSON file with the
parameters, as its last argument (see :mod:`freva_tool.inputs`).
freva-rest stores and validates manifests; it never imports a tool's code.

Paths may be relative to the tool, as in a repository of freva-forge;
:func:`resolve` makes them absolute for where a server installed it.

Everything here is pure: :func:`parse_manifest` takes the text of a file.
"""

import re
import shlex
import tomllib
from datetime import datetime
from pathlib import PurePosixPath
from typing import (
    Annotated,
    Any,
    Callable,
    Dict,
    List,
    Literal,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    Union,
)

from packaging.version import InvalidVersion, Version
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)

__all__ = [
    "FILE_NAME",
    "Manifest",
    "ManifestError",
    "Parameter",
    "parse_manifest",
    "coerce_value",
]

FILE_NAME = "freva-tool.toml"
"""The standalone manifest file."""

PYPROJECT_TABLE = ("tool", "freva", "tool")
"""Where the manifest lives in a ``pyproject.toml``."""

_NAME = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
_PARAMETER_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]{0,63}$")
_FACET = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_MEMORY = re.compile(r"^[1-9][0-9]*[KMGT]?$")
_TIME = re.compile(r"^(?:[0-9]+-)?[0-9]{1,2}:[0-9]{2}:[0-9]{2}$")

_TRUE = frozenset({"true", "yes", "on", "1"})
_FALSE = frozenset({"false", "no", "off", "0"})


class ManifestError(ValueError):
    """A manifest that breaks the rules; ``problems`` lists every one.

    Each problem names where it is (``parameters.fps.default``) and what is
    wrong with it.
    """

    def __init__(self, source: str, problems: Sequence[str]) -> None:
        self.source = source
        self.problems = list(problems)
        lines = "\n".join(f"  - {problem}" for problem in self.problems)
        super().__init__(f"{source}: the tool manifest is invalid:\n{lines}")


class _Strict(BaseModel):
    """Unknown keys are errors: a typo must not pass silently."""

    model_config = ConfigDict(extra="forbid", frozen=True)


# ---------------------------------------------------------------------------
# Values
# ---------------------------------------------------------------------------


def _to_int(value: Any) -> int:
    if isinstance(value, bool):
        raise ValueError("expected an integer, got a boolean")
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError:
            pass
    raise ValueError(f"expected an integer, got {value!r}")


def _to_float(value: Any) -> float:
    if isinstance(value, bool):
        raise ValueError("expected a number, got a boolean")
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            pass
    raise ValueError(f"expected a number, got {value!r}")


def _to_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str) and value.strip().lower() in _TRUE | _FALSE:
        return value.strip().lower() in _TRUE
    if isinstance(value, int) and value in (0, 1):
        return bool(value)
    raise ValueError(f"expected true or false, got {value!r}")


def _to_datetime(value: Any) -> str:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value.strip()).isoformat()
        except ValueError:
            pass
    raise ValueError(f"expected an ISO 8601 date and time, got {value!r}")


def _to_string(value: Any) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return str(value)
    raise ValueError(f"expected a string, got {value!r}")


def _to_path(value: Any) -> str:
    path = _to_string(value).strip()
    if not path:
        raise ValueError("expected a path, got an empty string")
    return path


def _to_range(value: Any) -> List[float]:
    """``[end]``, ``[start, end]`` or ``[start, end, step]``; ``a:b:c`` too."""
    if isinstance(value, str):
        value = [part for part in value.split(":")]
    if not isinstance(value, (list, tuple)) or not 1 <= len(value) <= 3:
        raise ValueError(
            f"expected [end], [start, end] or [start, end, step], got {value!r}"
        )
    numbers = [_to_float(item) for item in value]
    if len(numbers) == 1:
        numbers = [0.0, numbers[0], 1.0]
    elif len(numbers) == 2:
        numbers.append(1.0)
    start, end, step = numbers
    if step == 0:
        raise ValueError("the step of a range must not be 0")
    if (end - start) * step < 0:
        raise ValueError(f"the range {start} to {end} never ends with step {step}")
    return numbers


_SCALARS: Dict[str, Callable[[Any], Any]] = {
    "string": _to_string,
    "integer": _to_int,
    "float": _to_float,
    "bool": _to_bool,
    "datetime": _to_datetime,
    "path": _to_path,
    "databrowser": _to_string,
}


def coerce_value(parameter: "_Parameter", value: Any) -> Any:
    """Turn a given value into the parameter's type (lists if ``multiple``).

    Values come as TOML, JSON or command line strings: ``"3"`` is a fine
    integer. Dates and times come back as ISO 8601 strings, ranges as
    ``[start, end, step]``, so the result is JSON as it is.

    :raises ValueError: if the value doesn't fit, with the reason.
    """
    if parameter.type == "range":
        return _to_range(value)
    convert = _SCALARS[parameter.type]
    if parameter.multiple:
        items = list(value) if isinstance(value, (list, tuple)) else [value]
        values = [convert(item) for item in items]
        for item in values:
            parameter.check_choice(item)
        return values
    if isinstance(value, (list, tuple)):
        raise ValueError(
            "expected one value, got a list (set multiple = true to allow lists)"
        )
    result = convert(value)
    parameter.check_choice(result)
    return result


# ---------------------------------------------------------------------------
# Parameters
# ---------------------------------------------------------------------------


class _Parameter(_Strict):
    """What every parameter has."""

    type: str
    title: Optional[str] = None
    help: str = ""
    mandatory: bool = False
    multiple: bool = False
    default: Any = None
    choices: Optional[Tuple[Any, ...]] = None

    def check_choice(self, value: Any) -> None:
        """Refuse a value outside ``choices``."""
        if self.choices is not None and value not in self.choices:
            allowed = ", ".join(repr(c) for c in self.choices)
            raise ValueError(f"{value!r} is not one of {allowed}")

    @model_validator(mode="after")
    def _rules(self) -> "_Parameter":
        if self.mandatory and self.default is not None:
            raise ValueError(
                "mandatory and default exclude each other: a mandatory "
                "parameter has no default"
            )
        if self.choices is not None:
            if self.type not in ("string", "integer", "float"):
                raise ValueError("only string, integer and float take choices")
            if not self.choices:
                raise ValueError("choices must not be empty")
            convert = _SCALARS[self.type]
            object.__setattr__(self, "choices", tuple(convert(c) for c in self.choices))
        if self.default is not None:
            if isinstance(self.default, (list, tuple)) and not self.multiple:
                if self.type != "range":
                    raise ValueError(
                        "the default is a list, but the parameter takes one "
                        "value: set multiple = true for lists"
                    )
            object.__setattr__(self, "default", coerce_value(self, self.default))
        return self


class StringParameter(_Parameter):
    """Any text."""

    type: Literal["string"]


class IntegerParameter(_Parameter):
    """A whole number."""

    type: Literal["integer"]


class FloatParameter(_Parameter):
    """A number."""

    type: Literal["float"]


class BoolParameter(_Parameter):
    """True or false."""

    type: Literal["bool"]


class DatetimeParameter(_Parameter):
    """A date and time, ISO 8601."""

    type: Literal["datetime"]


class PathParameter(_Parameter):
    """A path on the system the tool runs on (not checked here)."""

    type: Literal["path"]


class RangeParameter(_Parameter):
    """``[start, end, step]``; ``[end]`` and ``[start, end]`` (step 1) too."""

    type: Literal["range"]

    @field_validator("multiple")
    @classmethod
    def _one_range(cls, value: bool) -> bool:
        if value:
            raise ValueError("a range parameter can't take several ranges")
        return value


class DatabrowserParameter(_Parameter):
    """A value of a search facet, searched in the databrowser.

    Parameters with the same ``search_result`` form one search: freva-rest
    runs it when a run is submitted, and the tool gets the files under that
    name. Without ``search_result`` the tool gets the value as it is.
    """

    type: Literal["databrowser"]
    search_key: Optional[str] = None
    """The facet; the parameter's name if not given."""
    constraint: Dict[str, Union[str, List[str]]] = Field(default_factory=dict)
    """Fixed values of other facets for the search."""
    search_result: Optional[str] = None

    @field_validator("search_key")
    @classmethod
    def _facet(cls, value: Optional[str]) -> Optional[str]:
        if value is not None and not _FACET.match(value):
            raise ValueError(f"{value!r} is not a valid facet name")
        return value

    @field_validator("constraint")
    @classmethod
    def _constraint(
        cls, value: Dict[str, Union[str, List[str]]]
    ) -> Dict[str, Union[str, List[str]]]:
        for key in value:
            if not _FACET.match(key):
                raise ValueError(f"{key!r} is not a valid facet name")
        return value

    @field_validator("search_result")
    @classmethod
    def _result(cls, value: Optional[str]) -> Optional[str]:
        if value is not None and not _PARAMETER_NAME.match(value):
            raise ValueError(f"{value!r} is not a valid name for a search result")
        return value

    def facet(self, name: str) -> str:
        """The facet this parameter sets, given its name."""
        return self.search_key or name

    def constraints(self) -> Dict[str, Tuple[str, ...]]:
        """The constraint values, always as tuples."""
        return {
            key: (value,) if isinstance(value, str) else tuple(value)
            for key, value in self.constraint.items()
        }


Parameter = Annotated[
    Union[
        StringParameter,
        IntegerParameter,
        FloatParameter,
        BoolParameter,
        DatetimeParameter,
        PathParameter,
        RangeParameter,
        DatabrowserParameter,
    ],
    Field(discriminator="type"),
]


# ---------------------------------------------------------------------------
# Running
# ---------------------------------------------------------------------------


def _relative_ok(value: str, what: str) -> str:
    """``value`` if it is absolute, or relative without leaving the tool."""
    if value.startswith("~"):
        raise ValueError(f"the {what} can't start with ~")
    if not value.startswith("/") and ".." in PurePosixPath(value).parts:
        raise ValueError(f"the {what} can't leave the tool's directory (..)")
    return value


class Environment(_Strict):
    """Where the tool's software is.

    ``pixi``: the name of an environment of the tool's ``pixi.toml`` (a
    tool from freva-forge); installing the tool builds it. ``prefix``: a
    conda or pixi prefix, absolute or relative to the tool. ``variables``
    are set when the tool runs (installing fills in the environment's
    activation, e.g. ``PROJ_DATA``).
    """

    prefix: Optional[str] = None
    pixi: Optional[Annotated[str, Field(pattern=r"^[a-z0-9][a-z0-9_-]*$")]] = None
    variables: Dict[str, str] = Field(default_factory=dict)

    @field_validator("prefix")
    @classmethod
    def _path(cls, value: Optional[str]) -> Optional[str]:
        return None if value is None else _relative_ok(value, "environment prefix")

    @field_validator("variables")
    @classmethod
    def _names(cls, value: Dict[str, str]) -> Dict[str, str]:
        bad = sorted(k for k in value if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", k))
        if bad:
            raise ValueError(f"not variable names: {', '.join(bad)}")
        return value

    @model_validator(mode="after")
    def _one(self) -> "Environment":
        if self.prefix is not None and self.pixi is not None:
            raise ValueError("give a pixi environment or a prefix, not both")
        return self


class Resources(_Strict):
    """What a run asks the workload manager for, by default."""

    cpus: Optional[int] = Field(default=None, ge=1)
    mem: Optional[str] = None
    time: Optional[str] = None

    @field_validator("mem")
    @classmethod
    def _mem(cls, value: Optional[str]) -> Optional[str]:
        if value is not None and not _MEMORY.match(value):
            raise ValueError(f"memory like 512M or 8G, got {value!r}")
        return value

    @field_validator("time")
    @classmethod
    def _time(cls, value: Optional[str]) -> Optional[str]:
        if value is not None and not _TIME.match(value):
            raise ValueError(f"time like 02:00:00 or 1-12:00:00, got {value!r}")
        return value


class Run(_Strict):
    """How the tool is started."""

    command: Tuple[str, ...]
    """No shell; the path of the job input is added as the last argument."""
    directory: Optional[str] = None
    """Where the command runs: absolute, or relative to the tool (the
    tool's own directory when it is installed). Without it, in the run's
    output directory (or the tool's directory, once installed)."""
    environment: Environment = Field(default_factory=Environment)
    resources: Resources = Field(default_factory=Resources)

    @field_validator("directory")
    @classmethod
    def _path(cls, value: Optional[str]) -> Optional[str]:
        return None if value is None else _relative_ok(value, "directory")

    @field_validator("command", mode="before")
    @classmethod
    def _split(cls, value: Any) -> Any:
        if isinstance(value, str):
            return shlex.split(value)
        return value

    @field_validator("command")
    @classmethod
    def _not_empty(cls, value: Tuple[str, ...]) -> Tuple[str, ...]:
        if not value or not all(part.strip() for part in value):
            raise ValueError("the command must not be empty")
        return value


# ---------------------------------------------------------------------------
# The manifest
# ---------------------------------------------------------------------------


class Manifest(_Strict):
    """A tool: what it is, how it runs and what it takes."""

    name: str
    version: str
    summary: str = Field(min_length=1)
    authors: Tuple[str, ...] = Field(min_length=1)
    title: Optional[str] = None
    description: str = ""
    run: Run
    parameters: Dict[str, Parameter] = Field(default_factory=dict)
    error_hint: str = ""
    """Shown to users when a run fails, e.g. where to ask for help."""

    @field_validator("name")
    @classmethod
    def _name(cls, value: str) -> str:
        if not _NAME.match(value):
            raise ValueError(
                f"{value!r}: lower case letters, digits, - and _, starting "
                "with a letter or digit, at most 64 characters"
            )
        return value

    @field_validator("version")
    @classmethod
    def _version(cls, value: str) -> str:
        try:
            return str(Version(value))
        except InvalidVersion:
            raise ValueError(
                f"{value!r} is not a PEP 440 version (e.g. 1.0.0, 1.0.0b1)"
            ) from None

    @field_validator("parameters")
    @classmethod
    def _parameter_names(cls, value: Dict[str, Any]) -> Dict[str, Any]:
        for name in value:
            if not _PARAMETER_NAME.match(name):
                raise ValueError(f"{name!r} is not a valid parameter name")
        return value

    @model_validator(mode="after")
    def _searches(self) -> "Manifest":
        problems = search_problems(self.parameters)
        if problems:
            raise ValueError("; ".join(problems))
        return self

    def searches(self) -> Dict[str, Dict[str, DatabrowserParameter]]:
        """The searches: ``search_result`` -> {parameter name: parameter}."""
        groups: Dict[str, Dict[str, DatabrowserParameter]] = {}
        for name, parameter in self.parameters.items():
            if isinstance(parameter, DatabrowserParameter) and parameter.search_result:
                groups.setdefault(parameter.search_result, {})[name] = parameter
        return groups


def search_problems(parameters: Mapping[str, Any]) -> List[str]:
    """What's wrong with the searches the parameters form.

    - A ``search_result`` must not be a parameter's name: both end up as
      keys of the same job input.
    - Within one search, no two parameters set the same facet, and no
      constraint fixes a facet another parameter sets or another
      constraint fixes differently.
    """
    groups: Dict[str, Dict[str, DatabrowserParameter]] = {}
    for name, parameter in parameters.items():
        if isinstance(parameter, DatabrowserParameter) and parameter.search_result:
            groups.setdefault(parameter.search_result, {})[name] = parameter
    problems: List[str] = []
    for result, members in sorted(groups.items()):
        if result in parameters:
            problems.append(f"search_result {result!r} is also the name of a parameter")
        facets: Dict[str, str] = {}
        for name, parameter in members.items():
            facet = parameter.facet(name)
            if facet in facets:
                problems.append(
                    f"search {result!r}: parameters {facets[facet]!r} and "
                    f"{name!r} both set the facet {facet!r}"
                )
            facets.setdefault(facet, name)
        fixed: Dict[str, Tuple[Tuple[str, ...], str]] = {}
        for name, parameter in members.items():
            for key, values in parameter.constraints().items():
                if key in facets:
                    problems.append(
                        f"search {result!r}: the constraint {key!r} of "
                        f"{name!r} fixes the facet that parameter "
                        f"{facets[key]!r} sets"
                    )
                elif key in fixed and set(fixed[key][0]) != set(values):
                    problems.append(
                        f"search {result!r}: the constraints {key!r} of "
                        f"{fixed[key][1]!r} and {name!r} differ"
                    )
                fixed.setdefault(key, (values, name))
    return problems


# ---------------------------------------------------------------------------
# Reading
# ---------------------------------------------------------------------------


def _location(loc: Tuple[Union[int, str], ...]) -> str:
    """``("parameters", "fps", "integer", "default")`` -> ``parameters.fps.default``.

    Leaves out the discriminator pydantic puts into the path.
    """
    kinds = {"string", "integer", "float", "bool", "datetime", "path", "range"}
    kinds.add("databrowser")
    parts = [str(part) for part in loc]
    if len(parts) > 2 and parts[0] == "parameters" and parts[2] in kinds:
        del parts[2]
    return ".".join(parts)


def _problems(error: ValidationError) -> List[str]:
    problems = []
    for item in error.errors():
        where = _location(tuple(item.get("loc", ())))
        message = str(item.get("msg", "")).removeprefix("Value error, ")
        if item.get("type") == "extra_forbidden":
            message = "unknown key"
        problems.append(f"{where}: {message}" if where else message)
    return problems


def manifest_table(data: Mapping[str, Any], source: str) -> Dict[str, Any]:
    """Find the manifest in a parsed file.

    A file with ``[tool.freva.tool]`` is a ``pyproject.toml``: the manifest
    is that table, and the version may come from ``[project]``. Any other
    file is the manifest itself.
    """
    table: Any = data
    for key in PYPROJECT_TABLE:
        table = table.get(key) if isinstance(table, Mapping) else None
    if table is None:
        if source.endswith("pyproject.toml"):
            raise ManifestError(
                source, ["no [tool.freva.tool] table: this is no Freva tool"]
            )
        return dict(data)
    if not isinstance(table, Mapping):
        raise ManifestError(source, ["[tool.freva.tool] must be a table"])
    manifest = dict(table)
    project = data.get("project")
    if "version" not in manifest and isinstance(project, Mapping):
        if "version" in project:
            manifest["version"] = project["version"]
    return manifest


def parse_manifest(text: str, source: str = FILE_NAME) -> Manifest:
    """Read a manifest from the text of a ``freva-tool.toml`` or ``pyproject.toml``.

    :param text: The file's content.
    :param source: The file's name, for the errors (and to tell a
        ``pyproject.toml`` without a manifest).
    :raises ManifestError: with every problem found.
    """
    try:
        data = tomllib.loads(text)
    except tomllib.TOMLDecodeError as error:
        raise ManifestError(source, [f"not valid TOML: {error}"]) from None
    try:
        return Manifest.model_validate(manifest_table(data, source))
    except ValidationError as error:
        raise ManifestError(source, _problems(error)) from None


def is_resolved(manifest: Manifest) -> bool:
    """Whether every path of ``manifest`` is absolute (it can run as it is)."""
    run = manifest.run
    return (
        (run.directory is None or run.directory.startswith("/"))
        and run.environment.pixi is None
        and (run.environment.prefix is None or run.environment.prefix.startswith("/"))
    )


def resolve(
    manifest: Manifest, root: str, variables: Optional[Mapping[str, str]] = None
) -> Manifest:
    """``manifest`` for the tool installed at ``root``: paths made absolute.

    The command runs in ``directory`` under ``root`` (``root`` itself
    without one); a pixi environment is ``root/.pixi/envs/<name>``;
    ``variables`` (the environment's activation) are added.
    """
    if not root.startswith("/"):
        raise ValueError("the tool's root must be an absolute path")
    base = PurePosixPath(root)
    run = manifest.run
    env = run.environment
    directory = run.directory or "."
    if not directory.startswith("/"):
        directory = str(base / directory) if directory != "." else str(base)
    prefix = env.prefix
    if env.pixi is not None:
        prefix = str(base / ".pixi" / "envs" / env.pixi)
    elif prefix is not None and not prefix.startswith("/"):
        prefix = str(base / prefix)
    environment = env.model_copy(
        update={
            "prefix": prefix,
            "pixi": None,
            "variables": {**env.variables, **(variables or {})},
        }
    )
    return manifest.model_copy(
        update={
            "run": run.model_copy(
                update={"directory": directory, "environment": environment}
            )
        }
    )
