"""Starting a tool and reading its results (freva_tool.runtime)."""

import json
from pathlib import Path

import pytest

from freva_tool.runtime import (
    INPUT_FILE,
    RESULTS_FILE,
    command_line,
    found_results,
    listed_results,
    result_type,
    results,
    tool_environment,
)

ENV_TOKEN = "FREVA_RUN_TOKEN"


def test_result_types() -> None:
    assert result_type("a/b.PNG") == "image"
    assert result_type("x.nc") == "data"
    assert result_type("log.txt") == "text"
    assert result_type("blob") == "other"


def test_environment(tmp_path: Path) -> None:
    env = tool_environment(
        {ENV_TOKEN: "frt_x", "PATH": "/usr/bin", "HOME": "/h"}, "/env", "r1", tmp_path
    )
    assert ENV_TOKEN not in env
    assert env["PATH"] == "/env/bin:/usr/bin"
    assert env["FREVA_RUN_ID"] == "r1" and env["FREVA_OUTPUT_DIR"] == str(tmp_path)
    assert tool_environment({}, None, "r", tmp_path).get("PATH") is None


def test_command_line(tmp_path: Path) -> None:
    (tmp_path / "bin").mkdir()
    (tmp_path / "bin" / "python").touch()
    found = command_line(["python", "a.py"], str(tmp_path), Path("/in.json"))
    assert found == [str(tmp_path / "bin" / "python"), "a.py", "/in.json"]
    assert command_line(["sh", "-c"], str(tmp_path), Path("/i"))[0] == "sh"
    assert command_line(["/bin/sh"], None, Path("/i")) == ["/bin/sh", "/i"]


def test_results(tmp_path: Path) -> None:
    (tmp_path / "sub").mkdir()
    for name in ("a.png", "sub/b.nc", INPUT_FILE, RESULTS_FILE):
        (tmp_path / name).write_text("x")
    found = found_results(tmp_path)
    assert [Path(r["path"]).name for r in found] == ["a.png", "b.nc"]
    listed = listed_results(
        tmp_path,
        [
            "a.png",
            {"path": "sub/b.nc", "databrowser": True},
            {"path": "/abs/c", "type": "text"},
        ],
    )
    assert listed[0] == {
        "path": str(tmp_path / "a.png"),
        "type": "image",
        "caption": "",
        "facets": None,
    }
    assert listed[1]["facets"] == {} and listed[2]["path"] == "/abs/c"
    assert listed[2]["type"] == "text"
    with pytest.raises(ValueError, match="list"):
        listed_results(tmp_path, {"path": "a"})
    with pytest.raises(ValueError, match="path"):
        listed_results(tmp_path, [{"caption": "no path"}])


def test_variables_and_secrets(tmp_path: Path) -> None:
    env = tool_environment(
        {"FREVA_TOKEN": "frvt_x", "PATH": "/usr/bin"},
        "/env",
        "r",
        tmp_path,
        {"PROJ_DATA": "/env/share/proj", "PATH": "/elsewhere"},
    )
    assert "FREVA_TOKEN" not in env
    assert env["PROJ_DATA"] == "/env/share/proj"
    assert env["PATH"] == "/env/bin:/usr/bin"


def test_results_file(tmp_path: Path) -> None:
    (tmp_path / "a.png").write_text("x")
    assert [Path(r["path"]).name for r in results(tmp_path)] == ["a.png"]
    (tmp_path / RESULTS_FILE).write_text(
        json.dumps([{"path": "a.png", "caption": "c"}])
    )
    assert results(tmp_path)[0]["caption"] == "c"
    (tmp_path / RESULTS_FILE).write_text("{not json")
    with pytest.raises(ValueError, match="isn't JSON"):
        results(tmp_path)
