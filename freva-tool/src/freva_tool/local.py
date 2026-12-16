"""Checking and trying a tool on one's own computer.

:func:`check` validates a tool's directory: its manifest, and that what
the manifest points at (the directory, the command, the pixi environment)
is there. :func:`try_tool` runs the tool as a server would, without one:
the searches' files are given, the job input is written to an output
directory, the command runs, and its results are checked.
"""

import json
import os
import secrets
import shutil
import subprocess
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from .inputs import InputError, job_input, resolve_parameters, search_facets
from .manifest import FILE_NAME, Manifest, ManifestError, parse_manifest, resolve
from .runtime import INPUT_FILE, command_line, results, tool_environment

PYPROJECT = "pyproject.toml"
PIXI = "pixi.toml"


class ToolError(ValueError):
    """The tool can't be checked or tried; the message says why."""


@dataclass
class Report:
    """What :func:`check` found."""

    root: Path
    manifest: Optional[Manifest] = None
    problems: List[str] = field(default_factory=list)
    """Things that must be fixed."""
    warnings: List[str] = field(default_factory=list)
    """Things that should be fixed (help texts, hints)."""

    @property
    def ok(self) -> bool:
        """No problems."""
        return not self.problems


def find_manifest(path: Path) -> Tuple[Path, Path]:
    """The tool's directory and its manifest file, from either.

    :raises ToolError: if there is no manifest.
    """
    if path.is_file():
        return path.parent.resolve(), path
    for name in (FILE_NAME, PYPROJECT):
        candidate = path / name
        if candidate.is_file():
            if name == PYPROJECT and "freva" not in _tool_table(candidate):
                continue
            return path.resolve(), candidate
    raise ToolError(f"{path}: no {FILE_NAME}, nor a {PYPROJECT} with [tool.freva.tool]")


def _tool_table(pyproject: Path) -> Dict[str, Any]:
    try:
        data = tomllib.loads(pyproject.read_text(encoding="utf-8"))
    except tomllib.TOMLDecodeError:
        return {}
    tool = data.get("tool", {})
    return tool if isinstance(tool, dict) else {}


def load(path: Path) -> Tuple[Path, Manifest]:
    """The tool's directory and its manifest.

    :raises ToolError: if there is none.
    :raises ManifestError: if it is invalid.
    """
    root, file = find_manifest(path)
    return root, parse_manifest(file.read_text(encoding="utf-8"), file.name)


def pixi_environments(root: Path) -> Optional[List[str]]:
    """The environments of the tool's pixi workspace, ``None`` without one."""
    for name, table in ((PIXI, None), (PYPROJECT, "pixi")):
        file = root / name
        if not file.is_file():
            continue
        try:
            data = tomllib.loads(file.read_text(encoding="utf-8"))
        except tomllib.TOMLDecodeError as error:
            raise ToolError(f"{file}: {error}") from None
        if table is not None:
            data = data.get("tool", {}).get(table)
            if not isinstance(data, dict):
                continue
        environments = data.get("environments", {})
        return ["default", *(e for e in environments if e != "default")]
    return None


def check(path: Path) -> Report:
    """Check the tool at ``path`` (its directory or manifest)."""
    try:
        root, manifest = load(path)
    except ToolError as error:
        return Report(Path(path), problems=[str(error)])
    except ManifestError as error:
        return Report(Path(path), problems=[str(error)])
    report = Report(root, manifest)
    run = manifest.run
    directory = root
    if run.directory is not None and not run.directory.startswith("/"):
        directory = root / run.directory
        if not directory.is_dir():
            report.problems.append(
                f"run.directory: {run.directory} isn't a directory of the tool"
            )
    program = run.command[0]
    if (
        "/" in program
        and not program.startswith("/")
        and not (directory / program).exists()
    ):
        report.problems.append(f"run.command: {program} isn't in {directory}")
    for part in run.command[1:]:
        if part.endswith((".py", ".R", ".jl", ".sh")) and not part.startswith("/"):
            if not (directory / part).exists():
                report.problems.append(f"run.command: {part} isn't in {directory}")
    env = run.environment
    if env.pixi is not None:
        try:
            known = pixi_environments(root)
        except ToolError as error:
            report.problems.append(str(error))
            known = []
        if known is None:
            report.problems.append(
                f"run.environment: pixi = {env.pixi!r}, but no {PIXI}"
            )
        elif known and env.pixi not in known:
            report.problems.append(
                f"run.environment: no pixi environment {env.pixi!r} "
                f"(there are: {', '.join(known)})"
            )
    if env.variables:
        report.warnings.append(
            "run.environment.variables: installing a tool sets these; a tool "
            "rarely needs its own"
        )
    if not manifest.title:
        report.warnings.append("title: a short title helps users find the tool")
    if not manifest.error_hint:
        report.warnings.append("error_hint: say where users can get help when it fails")
    for name, parameter in manifest.parameters.items():
        if not parameter.help:
            report.warnings.append(f"parameters.{name}: no help text")
    return report


def parse_values(arguments: Sequence[str]) -> Dict[str, Any]:
    """``key=value`` arguments; a key given twice makes a list.

    :raises ToolError: for an argument without ``=``.
    """
    values: Dict[str, Any] = {}
    for argument in arguments:
        key, sep, value = argument.partition("=")
        if not sep or not key:
            raise ToolError(f"not key=value: {argument!r}")
        if key in values:
            known = values[key]
            values[key] = [*known, value] if isinstance(known, list) else [known, value]
        else:
            values[key] = value
    return values


def parse_files(arguments: Sequence[str], base: Path) -> Dict[str, List[str]]:
    """``result=path`` arguments (globs allowed) as file lists per search."""
    files: Dict[str, List[str]] = {}
    for argument in arguments:
        result, sep, pattern = argument.partition("=")
        if not sep or not result:
            raise ToolError(f"not result=path: {argument!r}")
        where = Path(pattern)
        if where.is_absolute():
            start, pattern_ = Path(where.anchor), str(where.relative_to(where.anchor))
        else:
            start, pattern_ = base, pattern
        found = sorted(str(p.resolve()) for p in start.glob(pattern_) if p.is_file())
        if not found:
            raise ToolError(f"{result}: no files match {pattern}")
        files.setdefault(result, []).extend(found)
    return files


@dataclass
class TryResult:
    """How trying a tool went."""

    exit_code: int
    output_dir: Path
    results: List[Dict[str, Any]] = field(default_factory=list)
    problem: Optional[str] = None
    """Why the results are invalid, if they are."""


def job_files(
    manifest: Manifest, values: Mapping[str, Any], files: Mapping[str, List[str]]
) -> Dict[str, List[str]]:
    """The files for each search the run makes, as given.

    :raises ToolError: if a search has no files, or files are given for
        no search.
    """
    searches = search_facets(manifest, values)
    missing = sorted(set(searches) - set(files))
    if missing:
        hints = ", ".join(f"--files {m}=<path>" for m in missing)
        raise ToolError(
            f"no server searches here: give the files of {', '.join(missing)} ({hints})"
        )
    extra = sorted(set(files) - set(searches))
    if extra:
        raise ToolError(f"no search of the tool is called {', '.join(extra)}")
    return {name: list(files[name]) for name in searches}


def try_tool(
    path: Path,
    values: Mapping[str, Any],
    files: Mapping[str, List[str]],
    output_dir: Optional[Path] = None,
    use_pixi: bool = True,
    environ: Optional[Mapping[str, str]] = None,
) -> TryResult:
    """Run the tool at ``path`` locally, as a server's job would.

    With a pixi environment and ``use_pixi`` the command runs through
    ``pixi run`` (pixi must be installed); otherwise in the environment's
    prefix, if any.

    :raises ToolError: for a tool, values or files that can't be run.
    :raises ManifestError: for an invalid manifest.
    """
    root, manifest = load(path)
    try:
        resolved_values = resolve_parameters(manifest, values)
    except InputError as error:
        raise ToolError(str(error)) from None
    given = job_files(manifest, resolved_values, files)
    run_id = f"local-{secrets.token_hex(4)}"
    out = (output_dir or Path.cwd() / "freva-runs" / run_id).resolve()
    out.mkdir(parents=True, exist_ok=True)
    data = job_input(manifest, run_id, str(out), resolved_values, given)
    input_path = out / INPUT_FILE
    input_path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    env_spec = manifest.run.environment
    installed = resolve(manifest, str(root))
    prefix = installed.run.environment.prefix
    argv = command_line(
        manifest.run.command, None if env_spec.pixi else prefix, input_path
    )
    if env_spec.pixi and use_pixi:
        pixi = shutil.which("pixi")
        if pixi is None:
            raise ToolError(
                "the tool uses a pixi environment: install pixi, or use --no-pixi"
            )
        manifest_path = root / PIXI if (root / PIXI).is_file() else root / PYPROJECT
        argv = [
            pixi,
            "run",
            "--manifest-path",
            str(manifest_path),
            "--environment",
            env_spec.pixi,
            "--",
            *argv,
        ]
    env = tool_environment(
        dict(os.environ if environ is None else environ),
        prefix if not (env_spec.pixi and use_pixi) else None,
        run_id,
        out,
        installed.run.environment.variables,
    )
    cwd = installed.run.directory
    try:
        code = subprocess.run(argv, cwd=cwd, env=env, check=False).returncode
    except OSError as error:
        raise ToolError(f"the tool can't start: {error}") from None
    try:
        found = results(out)
    except ValueError as error:
        return TryResult(code, out, problem=str(error))
    missing = [r["path"] for r in found if not Path(r["path"]).exists()]
    problem = f"results that don't exist: {', '.join(missing)}" if missing else None
    return TryResult(code, out, found, problem)
