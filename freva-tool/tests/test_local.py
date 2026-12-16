"""Relative paths, resolving them, and checking and trying a tool locally."""

import json
import sys
import textwrap
from pathlib import Path

import pytest

from freva_tool import ManifestError, is_resolved, parse_manifest, resolve
from freva_tool.cli import main
from freva_tool.local import (
    ToolError,
    check,
    find_manifest,
    parse_files,
    parse_values,
    pixi_environments,
    try_tool,
)

HEAD = 'name = "t"\nversion = "1.0"\nsummary = "s"\nauthors = ["a"]\n'

SCRIPT = """
import json, pathlib, sys
job = json.loads(pathlib.Path(sys.argv[-1]).read_text())
out = pathlib.Path(job["output_dir"])
print("files", len(job["parameters"]["input_files"]), job["parameters"]["word"])
(out / "out.txt").write_text("hi")
if job["parameters"]["word"] == "bad":
    (out / "freva-results.json").write_text('[{"path": "missing.txt"}]')
sys.exit(3 if job["parameters"]["word"] == "fail" else 0)
"""


def make_tool(root: Path, run: str = "", extra: str = "") -> Path:
    (root / "src").mkdir(parents=True, exist_ok=True)
    (root / "src" / "main.py").write_text(SCRIPT)
    (root / "freva-tool.toml").write_text(
        HEAD
        + 'title = "T"\nerror_hint = "Ask."\n'
        + (run or f'[run]\ncommand = [{json.dumps(sys.executable)}, "src/main.py"]\n')
        + textwrap.dedent(
            """
            [parameters.variable]
            type = "databrowser"
            search_result = "input_files"
            default = "tas"
            help = "The variable."

            [parameters.word]
            type = "string"
            default = "hello"
            help = "A word."
            """
        )
        + extra
    )
    return root


def test_relative_paths() -> None:
    manifest = parse_manifest(
        HEAD + '[run]\ncommand = ["python", "a.py"]\ndirectory = "src"\n'
        'environment = { pixi = "default" }\n'
    )
    assert not is_resolved(manifest)
    installed = resolve(manifest, "/work/tools/t/1.0", {"PROJ_DATA": "/p"})
    assert is_resolved(installed)
    assert installed.run.directory == "/work/tools/t/1.0/src"
    assert installed.run.environment.prefix == "/work/tools/t/1.0/.pixi/envs/default"
    assert installed.run.environment.variables == {"PROJ_DATA": "/p"}
    plain = resolve(parse_manifest(HEAD + '[run]\ncommand = ["x"]\n'), "/opt/t")
    assert plain.run.directory == "/opt/t" and plain.run.environment.prefix is None
    prefixed = resolve(
        parse_manifest(
            HEAD + '[run]\ncommand = ["x"]\nenvironment = { prefix = "env" }\n'
        ),
        "/opt/t",
    )
    assert prefixed.run.environment.prefix == "/opt/t/env"
    with pytest.raises(ValueError, match="absolute"):
        resolve(manifest, "relative")


@pytest.mark.parametrize(
    ("run", "message"),
    [
        ('directory = "../elsewhere"', "leave the tool"),
        ('directory = "~/code"', "start with ~"),
        ('environment = { prefix = "/a", pixi = "default" }', "not both"),
        ('environment = { pixi = "Bad Name" }', "pixi"),
        ('environment = { variables = { "1X" = "y" } }', "not variable names"),
    ],
)
def test_bad_paths(run: str, message: str) -> None:
    with pytest.raises(ManifestError, match=message):
        parse_manifest(HEAD + f'[run]\ncommand = ["x"]\n{run}\n')


def test_find_manifest(tmp_path: Path) -> None:
    with pytest.raises(ToolError, match="no freva-tool.toml"):
        find_manifest(tmp_path)
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "x"\n')
    with pytest.raises(ToolError):
        find_manifest(tmp_path)
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "t"\nversion = "2.0"\n[tool.freva.tool]\nsummary = "s"\n'
    )
    assert find_manifest(tmp_path)[1].name == "pyproject.toml"
    make_tool(tmp_path)
    assert find_manifest(tmp_path)[1].name == "freva-tool.toml"
    assert find_manifest(tmp_path / "freva-tool.toml")[0] == tmp_path.resolve()


def test_check(tmp_path: Path) -> None:
    report = check(make_tool(tmp_path))
    assert report.ok and not report.warnings, report.problems + report.warnings
    broken = make_tool(
        tmp_path / "broken",
        run='[run]\ncommand = ["python", "src/gone.py"]\ndirectory = "nowhere"\n'
        'environment = { pixi = "plot", variables = { X = "1" } }\n',
    )
    report = check(broken)
    assert any("isn't a directory" in p for p in report.problems)
    assert any("src/gone.py" in p for p in report.problems)
    assert any("no pixi.toml" in p for p in report.problems)
    assert any("variables" in w for w in report.warnings)
    (broken / "pixi.toml").write_text(
        '[workspace]\nname = "t"\n[environments]\nother = []\n'
    )
    assert pixi_environments(broken) == ["default", "other"]
    assert any("no pixi environment 'plot'" in p for p in check(broken).problems)
    assert check(tmp_path / "empty").problems
    (tmp_path / "invalid").mkdir()
    (tmp_path / "invalid" / "freva-tool.toml").write_text('name = "x"\n')
    assert not check(tmp_path / "invalid").ok


def test_values_and_files(tmp_path: Path) -> None:
    assert parse_values(["a=1", "b=x", "a=2"]) == {"a": ["1", "2"], "b": "x"}
    with pytest.raises(ToolError):
        parse_values(["novalue"])
    (tmp_path / "d").mkdir()
    for name in ("1.nc", "2.nc"):
        (tmp_path / "d" / name).write_text("")
    files = parse_files(["in=d/*.nc", f"in={tmp_path}/d/1.nc"], tmp_path)
    assert [Path(f).name for f in files["in"]] == ["1.nc", "2.nc", "1.nc"]
    with pytest.raises(ToolError, match="no files"):
        parse_files(["in=nothing*"], tmp_path)
    with pytest.raises(ToolError):
        parse_files(["noresult"], tmp_path)


def test_try(
    tmp_path: Path, capfd: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)  # runs without -o go to ./freva-runs
    tool = make_tool(tmp_path / "tool")
    data = tmp_path / "a.nc"
    data.write_text("")
    outcome = try_tool(tool, {}, {"input_files": [str(data)]}, tmp_path / "out")
    assert outcome.exit_code == 0 and outcome.problem is None
    assert [Path(r["path"]).name for r in outcome.results] == ["out.txt"]
    assert "files 1 hello" in capfd.readouterr().out
    job = json.loads((tmp_path / "out" / "freva-run.json").read_text())
    assert job["parameters"]["input_files"] == [str(data)]
    assert try_tool(tool, {"word": "fail"}, {"input_files": [str(data)]}).exit_code == 3
    bad = try_tool(tool, {"word": "bad"}, {"input_files": [str(data)]}, tmp_path / "b")
    assert bad.problem and "missing.txt" in bad.problem
    with pytest.raises(ToolError, match="--files input_files"):
        try_tool(tool, {}, {})
    with pytest.raises(ToolError, match="no search"):
        try_tool(tool, {}, {"input_files": ["x"], "other": ["y"]})
    with pytest.raises(ToolError, match="word"):
        try_tool(tool, {"nope": 1}, {"input_files": [str(data)]})


def test_try_with_pixi_needs_pixi(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tool = make_tool(
        tmp_path,
        run=f'[run]\ncommand = [{json.dumps(sys.executable)}, "src/main.py"]\n'
        'environment = { pixi = "default" }\n',
    )
    (tmp_path / "pixi.toml").write_text('[workspace]\nname = "t"\n')
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("shutil.which", lambda name: None)
    with pytest.raises(ToolError, match="install pixi"):
        try_tool(tool, {}, {"input_files": [str(tmp_path / "src" / "main.py")]})
    outcome = try_tool(
        tool, {}, {"input_files": [str(tmp_path / "src" / "main.py")]}, use_pixi=False
    )
    assert outcome.exit_code == 0


def test_cli(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    tool = make_tool(tmp_path / "tool")
    assert main(["check", str(tool)]) == 0
    assert "t 1.0: ok" in capsys.readouterr().out
    assert main(["config", str(tool)]) == 0
    assert 'word = "hello"' in capsys.readouterr().out
    (tmp_path / "a.nc").write_text("")
    monkeypatch.chdir(tmp_path)
    code = main(
        [
            "try",
            str(tool),
            "word=yo",
            "--files",
            "input_files=a.nc",
            "-o",
            str(tmp_path / "o"),
        ]
    )
    assert code == 0
    assert "Exit code: 0" in capsys.readouterr().err
    monkeypatch.chdir(tool)
    assert main(["try", "word=fail", "-f", f"input_files={tmp_path}/a.nc"]) == 3
    assert main(["try", "--files", "input_files=nothing"]) == 2
    assert main(["check", str(tmp_path / "missing")]) == 1
    (tool / "freva-tool.toml").write_text(
        (tool / "freva-tool.toml").read_text().replace('help = "A word."\n', "")
    )
    assert main(["check", "--strict", str(tool)]) == 1
