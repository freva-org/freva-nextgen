"""Installing a tool on a Freva server's HPC system, for admins.

::

    freva-client tool install freva-forge/animator@v1.0.0 --into /work/freva/tools

1. Fetch the tool: a GitHub repository (``owner/name``), any git URL, or
   a local directory; at a tag or branch (``@ref``).
2. Put it at ``<into>/<name>/<version>`` (the manifest's version).
3. Build its pixi environment there (``pixi install --frozen``) and read
   the environment's activation (``pixi shell-hook --json``), so the
   compute nodes need no pixi.
4. Register it with the server, its paths resolved against that directory.

Run it on a machine that sees the HPC file system, as an admin of the
server. git and pixi must be installed.
"""

import json
import os
import shutil
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from freva_tool.local import PIXI, PYPROJECT, find_manifest, load

Runner = Callable[[Sequence[str], Optional[Path]], str]
SHELL_ONLY = frozenset({"PATH", "CONDA_SHLVL", "CONDA_DEFAULT_ENV"})
"""Variables of an interactive shell, not of the environment (with PIXI_*)."""


class InstallError(RuntimeError):
    """The tool can't be installed; the message says why."""


@dataclass(frozen=True)
class Source:
    """Where a tool comes from."""

    location: str
    """A git URL or a local directory."""
    ref: Optional[str]
    """A tag or branch; ``None``: the default branch (or the directory)."""
    local: bool


def parse_source(text: str) -> Source:
    """``owner/name[@ref]``, ``<git url>[@ref]`` or a local directory."""
    location, ref = text, None
    tail = text.rsplit("/", 1)[-1]
    if "@" in tail:
        location, ref = text.rsplit("@", 1)
    path = Path(location).expanduser()
    if path.is_dir():
        return Source(str(path.resolve()), ref, local=True)
    if "://" not in location and not location.startswith("git@"):
        if location.count("/") != 1:
            raise InstallError(f"not owner/name, a git URL or a directory: {text}")
        location = f"https://github.com/{location}.git"
    return Source(location, ref, local=False)


def run(argv: Sequence[str], cwd: Optional[Path] = None) -> str:
    """Run a command; its output.

    :raises InstallError: if it fails or isn't installed.
    """
    try:
        done = subprocess.run(
            list(argv), cwd=cwd, check=False, capture_output=True, text=True
        )
    except FileNotFoundError:
        raise InstallError(f"{argv[0]} isn't installed") from None
    if done.returncode != 0:
        raise InstallError(f"{' '.join(argv)} failed:\n{done.stderr.strip()}")
    return done.stdout


def activation(
    shell_hook: str, environ: Mapping[str, str]
) -> Tuple[Optional[str], Dict[str, str]]:
    """The prefix and the variables an environment's activation sets,
    from ``pixi shell-hook --json``: those that differ from ``environ``,
    without ``PATH`` (the prefix's ``bin`` goes first anyway) and pixi's
    own bookkeeping (``PIXI_*``, which would name the installer's paths)."""
    data = json.loads(shell_hook)
    found = data.get("environment_variables", {})
    prefix = found.get("CONDA_PREFIX")
    variables = {
        k: str(v)
        for k, v in found.items()
        if k not in SHELL_ONLY
        and not k.startswith("PIXI_")
        and environ.get(k) != str(v)
    }
    return prefix, variables


def fetch(source: Source, target: Path, runner: Runner = run) -> None:
    """Put the tool's files at ``target`` (which must not exist)."""
    if source.local:
        shutil.copytree(
            source.location,
            target,
            ignore=shutil.ignore_patterns(".pixi", ".git", "__pycache__", "freva-runs"),
        )
        return
    argv: List[str] = ["git", "clone", "--depth", "1"]
    if source.ref:
        argv += ["--branch", source.ref]
    runner([*argv, source.location, str(target)], None)
    shutil.rmtree(target / ".git", ignore_errors=True)


@dataclass(frozen=True)
class Installed:
    """An installed tool."""

    name: str
    version: str
    root: Path
    manifest: str
    """The manifest's text."""
    source: str
    """The manifest's file name."""
    variables: Dict[str, str]


def install_files(
    source: Source,
    into: Path,
    replace: bool = False,
    runner: Runner = run,
    environ: Optional[Mapping[str, str]] = None,
) -> Installed:
    """Steps 1 to 3: the tool at ``<into>/<name>/<version>``, its
    environment built."""
    into = into.resolve()
    into.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".install-", dir=into))
    try:
        fetch(source, staging / "tool", runner)
        _, manifest = load(staging / "tool")
        root = into / manifest.name / manifest.version
        if root.exists():
            if not replace:
                raise InstallError(f"{root} exists: use --replace")
            shutil.rmtree(root)
        root.parent.mkdir(parents=True, exist_ok=True)
        (staging / "tool").rename(root)
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    _, manifest_file = find_manifest(root)
    variables: Dict[str, str] = {}
    env = manifest.run.environment
    if env.pixi is not None:
        pixi_file = root / PIXI if (root / PIXI).is_file() else root / PYPROJECT
        common = ["--manifest-path", str(pixi_file), "--environment", env.pixi]
        runner(["pixi", "install", "--frozen", *common], root)
        hook = runner(["pixi", "shell-hook", "--json", *common], root)
        _, variables = activation(hook, os.environ if environ is None else environ)
    return Installed(
        manifest.name,
        manifest.version,
        root,
        manifest_file.read_text(encoding="utf-8"),
        manifest_file.name,
        variables,
    )


def install(
    source: str,
    into: Path,
    replace: bool = False,
    host: Optional[str] = None,
    runner: Runner = run,
) -> Installed:
    """Install a tool and register it with the server (all four steps)."""
    from . import tools

    installed = install_files(parse_source(source), into, replace, runner)
    tools.register(
        installed.manifest,
        installed.source,
        replace,
        host=host,
        root=str(installed.root),
        variables=installed.variables,
    )
    return installed
