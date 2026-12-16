"""Runs: states, tokens, visibility, history queries; sealed gateway tokens;
the sweep. Pure parts, without a server."""

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List
from unittest import mock

import pytest

from freva_rest.projects.access import hash_token
from freva_rest.tools import secret
from freva_rest.tools.runs import (
    HistoryFilter,
    Viewer,
    check_flag_change,
    check_output_dir,
    history_query,
    is_run_token,
    may_change,
    may_read,
    new_run_id,
    new_run_token,
    output_dir,
    run_of_token,
    status_from_job,
    time_limit,
    token_expiry,
    token_matches,
)

NOW = datetime(2026, 12, 16, 12, tzinfo=timezone.utc)


def test_run_tokens() -> None:
    run = new_run_id()
    token = new_run_token(run)
    assert is_run_token(token) and run_of_token(token) == run
    assert token_matches(token, hash_token(token))
    assert not token_matches(token, None)
    assert not token_matches(token, hash_token(new_run_token(run)))
    assert run_of_token("frt_short_x") is None
    assert run_of_token("frvt_0123456789abcdef_" + "x" * 40) is None


def test_time_limits() -> None:
    assert time_limit("02:00:00") == timedelta(hours=2)
    assert time_limit("1-12:30:00") == timedelta(days=1, hours=12, minutes=30)
    assert time_limit(None) is None and time_limit("2h") is None
    assert token_expiry(NOW, None) == NOW + timedelta(days=7)
    assert token_expiry(NOW, "01:00:00") == NOW + timedelta(days=2, hours=2)


def test_output_dir() -> None:
    assert (
        output_dir("~/runs/{tool}/{run}", user="jane", project="x", tool="t", run="r")
        == "~/runs/t/r"
    )
    assert output_dir("/work/{project}/{user}", user="j", project="p", tool="", run="")
    with pytest.raises(ValueError, match="placeholders"):
        check_output_dir("/work/{home}")
    with pytest.raises(ValueError, match="absolute"):
        check_output_dir("runs/{run}")


@pytest.mark.parametrize(
    ("current", "job", "refine", "expected"),
    [
        ("submitting", {"status": "QUEUED"}, False, "queued"),
        ("queued", {"status": "RUNNING"}, False, "running"),
        ("running", {"status": "RUNNING"}, False, None),
        ("running", {"status": "ENDED", "final": False}, False, None),
        (
            "running",
            {"status": "ENDED", "final": True, "outcome": "timeout"},
            False,
            "timeout",
        ),
        (
            "running",
            {"status": "ENDED", "final": True, "outcome": "completed"},
            False,
            "failed",
        ),
        (
            "running",
            {"status": "ENDED", "final": True, "outcome": None},
            False,
            "failed",
        ),
        (
            "failed",
            {"status": "ENDED", "final": True, "outcome": "cancelled"},
            True,
            "cancelled",
        ),
        (
            "failed",
            {"status": "ENDED", "final": True, "outcome": "cancelled"},
            False,
            None,
        ),
        (
            "completed",
            {"status": "ENDED", "final": True, "outcome": "failed"},
            True,
            None,
        ),
    ],
)
def test_status_from_job(
    current: str, job: Dict[str, Any], refine: bool, expected: Any
) -> None:
    assert status_from_job(current, job, refine) == expected


def test_who_sees_what() -> None:
    run = {"owner": "jane", "flag": "private", "shared_with": ["bob"]}
    jane, bob, eve, boss = (
        Viewer("jane"),
        Viewer("bob"),
        Viewer("eve"),
        Viewer("x", True),
    )
    assert may_read(run, jane) and may_read(run, boss)
    assert not may_read(run, bob) and not may_read(run, eve)
    assert may_read({**run, "flag": "shared"}, bob)
    assert not may_read({**run, "flag": "shared"}, eve)
    assert may_read({**run, "flag": "public"}, eve)
    assert may_change(run, jane) and may_change(run, boss)
    assert not may_change({**run, "flag": "public"}, eve)


def test_history_query() -> None:
    mine = history_query(Viewer("jane"), HistoryFilter())
    assert {"owner": "jane"} in mine["$and"]
    assert {"flag": {"$ne": "deleted"}} in mine["$and"]
    wide = history_query(
        Viewer("jane"),
        HistoryFilter(
            everyone=True,
            tool="t",
            status=frozenset({"failed"}),
            flag=frozenset({"deleted"}),
            text="a.b",
            since=NOW,
            until=NOW,
        ),
    )
    parts = wide["$and"]
    assert {"owner": "jane"} not in parts
    assert any("$or" in p and {"flag": "public"} in p["$or"] for p in parts)
    assert {"tool.name": "t"} in parts and {"status": {"$in": ["failed"]}} in parts
    assert {"flag": {"$in": ["deleted"]}} in parts
    assert {"caption": {"$regex": r"a\.b", "$options": "i"}} in parts[-2]["$or"]
    assert {"created_at": {"$gte": NOW, "$lt": NOW}} in parts
    admin = history_query(Viewer("boss", True), HistoryFilter(owner="jane"))
    assert admin == {"$and": [{"owner": "jane"}, {"flag": {"$ne": "deleted"}}]}


def test_flag_changes() -> None:
    assert check_flag_change("public", ["bob", "a.b@x"]) is None
    assert check_flag_change("secret", None)
    assert check_flag_change(None, ["no spaces"])


def test_sealing() -> None:
    key = secret.load_key(secret.new_key())
    sealed = secret.seal(key, "jg_abc", "jane http://gate")
    assert "jg_abc" not in sealed
    assert secret.unseal(key, sealed, "jane http://gate") == "jg_abc"
    with pytest.raises(secret.Unsealable):
        secret.unseal(key, sealed, "eve http://gate")
    with pytest.raises(secret.Unsealable):
        secret.unseal(secret.load_key(secret.new_key()), sealed, "jane http://gate")
    with pytest.raises(secret.Unsealable):
        secret.unseal(key, "v0:abc", "jane http://gate")
    with pytest.raises(secret.Unsealable):
        secret.unseal(key, "v1:not base64!", "jane http://gate")
    for bad in ("", "not base64!", "c2hvcnQ="):
        with pytest.raises(secret.BadKey):
            secret.load_key(bad)


def test_sweep_refreshes_active_runs() -> None:
    from freva_rest.tools import service

    runs: List[Dict[str, Any]] = [
        {"_id": "a", "status": "running", "owner": "jane", "job": {"id": "1"}},
        {"_id": "b", "status": "queued", "owner": "jane", "job": {"id": "2"}},
    ]

    class Store:
        def __init__(self, db: Any) -> None:
            pass

        async def active(self, older: datetime) -> List[Dict[str, Any]]:
            return runs

    async def refresh(config: Any, store: Any, run: Dict[str, Any], force: bool) -> Any:
        assert force
        return {**run, "status": "failed" if run["_id"] == "a" else run["status"]}

    ctx = mock.Mock()
    ctx.config.jobgate_url = "http://gate"
    with (
        mock.patch.object(service, "RunStore", Store),
        mock.patch.object(service, "refresh_run", refresh),
    ):
        assert asyncio.run(service.sweep([ctx])) == 1
    ctx.config.jobgate_url = ""
    assert asyncio.run(service.sweep([ctx])) == 0


def test_resources() -> None:
    from freva_rest.tools.service import ToolsError, resources
    from freva_tool.manifest import parse_manifest

    manifest = parse_manifest(
        'name = "t"\nversion = "1"\nsummary = "s"\nauthors = ["a"]\n'
        '[run]\ncommand = ["x"]\n[run.resources]\ncpus = 2\nmem = "4G"\n'
    )
    assert resources(manifest, {"time": "01:00:00", "cpus": None}) == {
        "cpus": 2,
        "mem": "4G",
        "time": "01:00:00",
    }
    with pytest.raises(ToolsError, match="unknown"):
        resources(manifest, {"gpus": 1})
    with pytest.raises(ToolsError, match="memory"):
        resources(manifest, {"mem": "lots"})


def test_rest_token_key_command(capsys: pytest.CaptureFixture[str]) -> None:
    from freva_rest.tokens import main

    assert main(["key"]) == 0
    assert len(secret.load_key(capsys.readouterr().out.strip())) == 32


def test_jobgate_client() -> None:
    import httpx

    from freva_rest.tools.jobgate import CALLER_HEADER, Jobgate, JobgateError

    seen: List[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        path = request.url.path
        if path == "/api/v1/tokens":
            return httpx.Response(201, json={"id": "t", "token": "jg_x"})
        if path.startswith("/api/v1/tokens/"):
            return httpx.Response(204)
        if path == "/api/v1/jobs" and request.method == "POST":
            return httpx.Response(201, json={"id": "j", "status": "QUEUED"})
        if path == "/api/v1/jobs":
            return httpx.Response(200, json=[{"id": "j"}])
        if path == "/api/v1/jobs/gone":
            return httpx.Response(404, json={"detail": "No such job."})
        if path == "/api/v1/jobs/broken":
            return httpx.Response(500, text="oops")
        return httpx.Response(200, json={"id": "j", "status": "ENDED"})

    gate = Jobgate("http://gate", "jgc_x", transport=httpx.MockTransport(answer))
    assert asyncio.run(gate.new_token("idp", NOW, "l"))["token"] == "jg_x"
    assert seen[-1].headers[CALLER_HEADER] == "jgc_x"
    assert seen[-1].headers["authorization"] == "Bearer idp"
    assert b"2026-12-16" in seen[-1].content
    asyncio.run(gate.revoke_token("jg_x", "t"))
    job = asyncio.run(
        gate.submit("jg_x", "freva-client", ["tool"], {}, "n", {"cpus": 1, "mem": None})
    )
    assert job["id"] == "j" and b'"mem"' not in seen[-1].content
    assert asyncio.run(gate.jobs("jg_x")) == [{"id": "j"}]
    assert asyncio.run(gate.job("jg_x", "j"))["status"] == "ENDED"
    assert asyncio.run(gate.cancel("jg_x", "j"))["id"] == "j"
    with pytest.raises(JobgateError, match="No such job") as error:
        asyncio.run(gate.job("jg_x", "gone"))
    assert error.value.status == 404
    with pytest.raises(JobgateError, match="oops"):
        asyncio.run(gate.job("jg_x", "broken"))

    def down(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused")

    gate = Jobgate("http://gate", "jgc_x", transport=httpx.MockTransport(down))
    with pytest.raises(JobgateError, match="not reachable") as error:
        asyncio.run(gate.jobs("jg_x"))
    assert error.value.status == 502


def test_searches_are_databrowser_facets() -> None:
    """A tool's searches are in the databrowser's terms: its filters take them."""
    from freva_rest.databrowser_api.core import facet_filters
    from freva_tool import parse_manifest, resolve_parameters, search_facets

    manifest = parse_manifest(
        'name = "t"\nversion = "1"\nsummary = "s"\nauthors = ["a"]\n'
        '[run]\ncommand = ["x"]\n'
        '[parameters.variable]\ntype = "databrowser"\nsearch_result = "files"\n'
        'multiple = true\ndefault = ["tas", "pr"]\n'
        '[parameters.experiment]\ntype = "databrowser"\nsearch_result = "files"\n'
        'default = "historical"\n'
    )
    searches = search_facets(manifest, resolve_parameters(manifest, {}))
    assert searches["files"] == {
        "variable": ["tas", "pr"],
        "experiment": ["historical"],
    }
    assert len(facet_filters(searches["files"], ())) == 2
