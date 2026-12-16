"""Installing a tool: sources, fetching, the pixi environment, registering."""

import json
from pathlib import Path
from typing import List, Optional, Sequence
from unittest import mock

import pytest

from freva_client.tool_install import (
    InstallError,
    activation,
    install,
    install_files,
    parse_source,
    run,
)

MANIFEST = """name = "demo"
version = "1.2.0"
summary = "A demo."
authors = ["A <a@b.c>"]

[run]
command = ["python", "src/main.py"]
environment = { pixi = "default" }
"""


def make_tool(root: Path, manifest: str = MANIFEST) -> Path:
    (root / "src").mkdir(parents=True)
    (root / "src" / "main.py").write_text("print('hi')\n")
    (root / "freva-tool.toml").write_text(manifest)
    (root / "pixi.toml").write_text('[workspace]\nname = "demo"\n')
    (root / ".pixi").mkdir()
    return root


class FakeRunner:
    """Records commands; ``git clone`` makes a tool, ``shell-hook`` answers."""

    def __init__(self, tool: Optional[Path] = None) -> None:
        self.calls: List[List[str]] = []
        self.tool = tool

    def __call__(self, argv: Sequence[str], cwd: Optional[Path]) -> str:
        self.calls.append(list(argv))
        if argv[:2] == ["git", "clone"]:
            target = Path(argv[-1])
            make_tool(target)
            (target / ".git").mkdir()
        if "shell-hook" in argv:
            prefix = f"{cwd}/.pixi/envs/default"
            return json.dumps(
                {
                    "environment_variables": {
                        "CONDA_PREFIX": prefix,
                        "PATH": f"{prefix}/bin:/usr/bin",
                        "PROJ_DATA": f"{prefix}/share/proj",
                        "HOME": "/home/me",
                        "PIXI_EXE": "/home/admin/.pixi/bin/pixi",
                        "CONDA_SHLVL": "1",
                    }
                }
            )
        return ""


def test_sources(tmp_path: Path) -> None:
    gh = parse_source("freva-forge/animator@v1.0.0")
    assert (gh.location, gh.ref, gh.local) == (
        "https://github.com/freva-forge/animator.git",
        "v1.0.0",
        False,
    )
    assert parse_source("freva-forge/animator").ref is None
    url = parse_source("https://gitlab.example.org/a/b.git@main")
    assert (url.location, url.ref) == ("https://gitlab.example.org/a/b.git", "main")
    ssh = parse_source("git@github.com:freva-forge/animator.git")
    assert ssh.location == "git@github.com:freva-forge/animator.git" and ssh.ref is None
    local = parse_source(str(tmp_path))
    assert local.local and local.location == str(tmp_path.resolve())
    with pytest.raises(InstallError):
        parse_source("not-a-repo")


def test_activation() -> None:
    hook = json.dumps(
        {
            "environment_variables": {
                "CONDA_PREFIX": "/e",
                "PATH": "/e/bin",
                "A": "1",
                "B": "2",
            }
        }
    )
    prefix, variables = activation(hook, {"B": "2"})
    assert prefix == "/e" and variables == {"CONDA_PREFIX": "/e", "A": "1"}


def test_install_from_git(tmp_path: Path) -> None:
    runner = FakeRunner()
    installed = install_files(
        parse_source("freva-forge/demo@v1.2.0"),
        tmp_path / "tools",
        runner=runner,
        environ={"HOME": "/home/me"},
    )
    root = tmp_path / "tools" / "demo" / "1.2.0"
    assert installed.root == root and (root / "src" / "main.py").is_file()
    assert not (root / ".git").exists()
    assert runner.calls[0][:6] == ["git", "clone", "--depth", "1", "--branch", "v1.2.0"]
    assert runner.calls[1][:3] == ["pixi", "install", "--frozen"]
    assert installed.variables == {
        "CONDA_PREFIX": f"{root}/.pixi/envs/default",
        "PROJ_DATA": f"{root}/.pixi/envs/default/share/proj",
    }
    assert (
        'name = "demo"' in installed.manifest and installed.source == "freva-tool.toml"
    )
    assert not [
        p for p in (tmp_path / "tools").iterdir() if p.name.startswith(".install")
    ]
    with pytest.raises(InstallError, match="--replace"):
        install_files(
            parse_source("freva-forge/demo"), tmp_path / "tools", runner=runner
        )
    install_files(
        parse_source("freva-forge/demo"),
        tmp_path / "tools",
        replace=True,
        runner=runner,
    )


def test_install_from_a_directory(tmp_path: Path) -> None:
    source = make_tool(
        tmp_path / "src-tool",
        MANIFEST.replace('environment = { pixi = "default" }\n', ""),
    )
    runner = FakeRunner()
    installed = install_files(
        parse_source(str(source)), tmp_path / "tools", runner=runner
    )
    assert runner.calls == []  # no git, no pixi
    assert installed.variables == {} and not (installed.root / ".pixi").exists()


def test_install_registers(tmp_path: Path) -> None:
    runner = FakeRunner()
    with mock.patch("freva_client.tools.register") as register:
        installed = install(
            "freva-forge/demo@v1.2.0", tmp_path, host="h", runner=runner
        )
    args, kwargs = register.call_args
    assert args[0] == installed.manifest and args[1] == "freva-tool.toml"
    assert kwargs["root"] == str(tmp_path.resolve() / "demo" / "1.2.0")
    assert kwargs["host"] == "h" and "PROJ_DATA" in kwargs["variables"]


def test_run() -> None:
    assert run(["echo", "hi"]).strip() == "hi"
    with pytest.raises(InstallError, match="isn't installed"):
        run(["no-such-program-here"])
    with pytest.raises(InstallError, match="failed"):
        run(["false"])
