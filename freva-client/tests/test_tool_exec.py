"""The job side of a run, and the server-sent events parser."""

from pathlib import Path

import pytest

from freva_client.tool_exec import ENV_TOKEN, ExecError, exec_run, preview
from freva_client.tools import parse_events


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
