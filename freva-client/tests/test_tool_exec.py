"""The job side of a run: pure helpers, and the server-sent events parser."""

from pathlib import Path

import pytest

from freva_client.tool_exec import (
    ENV_TOKEN,
    INPUT_FILE,
    RESULTS_FILE,
    ExecError,
    command_line,
    exec_run,
    found_results,
    listed_results,
    preview,
    result_type,
    tool_environment,
)
from freva_client.tools import parse_events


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


def test_preview(tmp_path: Path) -> None:
    png = tmp_path / "a.png"
    png.write_bytes(
        bytes.fromhex(
            "89504e470d0a1a0a0000000d4948445200000001000000010806000000"
            "1f15c4890000000d49444154789c6360000002000154a24f5d0000000049454e44ae426082"
        )
    )
    found = preview(png)
    assert found is not None and found[0] == "image/png"
    assert preview(tmp_path / "missing.png") is None
    (tmp_path / "a.svg").write_text("<svg/>")
    assert preview(tmp_path / "a.svg") is None


def test_exec_needs_a_run_token() -> None:
    with pytest.raises(ExecError, match=ENV_TOKEN):
        exec_run("r", "http://localhost", environ={})


def test_parse_events() -> None:
    lines = [
        ": a comment",
        "id: 3",
        "event: output",
        'data: {"seq": 3, "text": "a"}',
        "",
        "event: end",
        'data: {"status":',
        'data: "completed"}',
        "",
        "",
    ]
    assert list(parse_events(iter(lines))) == [
        {"id": "3", "event": "output", "data": {"seq": 3, "text": "a"}},
        {"event": "end", "data": {"status": "completed"}},
    ]
