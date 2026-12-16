"""Tools from registration to history, through a (fake) jobgate.

The jobs are real processes running ``freva-client tool exec``, which
talks to the test server with its run token, like on a cluster.
"""

import json
import sys
import time
from datetime import datetime, timezone
from getpass import getuser
from pathlib import Path
from typing import Any, Dict, Iterator, List
from unittest import mock

import pytest
import requests
from typer.testing import CliRunner

from freva_client import tools
from freva_client.cli import app as cli_app

from ..conftest import rest
from ..fake_jobgate import CALLER_TOKEN, FakeJobgate, serve

TOOL_SCRIPT = r"""
import json, sys, time, pathlib
job = json.loads(pathlib.Path(sys.argv[-1]).read_text())
p = job["parameters"]
out = pathlib.Path(job["output_dir"])
print("tool", job["tool"]["name"], "files", len(p["input_files"]), flush=True)
print("on stderr", file=sys.stderr, flush=True)
if p["mode"] == "fail":
    sys.exit(3)
if p["mode"] == "sleep":
    time.sleep(120)
if p["mode"] == "loud":
    for _ in range(1500):
        print("y" * 1023)
# a 1x1 PNG
(out / "plot.png").write_bytes(bytes.fromhex(
    "89504e470d0a1a0a0000000d4948445200000001000000010806000000"
    "1f15c4890000000d49444154789c6360000002000154a24f5d0000000049454e44ae426082"))
import numpy as np, pandas as pd, xarray as xr
times = pd.date_range("2000-01-01", periods=3, freq="D")
xr.Dataset({"tas": (("time",), np.arange(3.0))}, coords={"time": times},
           attrs={"frequency": "day"}).to_netcdf(out / "mean.nc")
(out / "freva-results.json").write_text(json.dumps([
    {"path": "plot.png", "caption": "A plot"},
    {"path": "mean.nc", "databrowser": {"project": "tool-test"}},
]))
print("done", flush=True)
"""


def manifest(script: Path, version: str = "1.0.0") -> str:
    return f'''
name = "tester"
version = "{version}"
summary = "A tool for the tests."
authors = ["Test <t@example.org>"]

[run]
command = [{json.dumps(sys.executable)}, {json.dumps(str(script))}]

[run.resources]
cpus = 1
time = "00:10:00"

[parameters.variable]
type = "databrowser"
search_key = "variable"
search_result = "input_files"
multiple = true
default = ["ua"]

[parameters.mode]
type = "string"
choices = ["ok", "fail", "sleep", "loud"]
default = "ok"
'''


@pytest.fixture(scope="module")
def gate() -> Iterator[FakeJobgate]:
    yield serve()


@pytest.fixture()
def tools_on(
    gate: FakeJobgate, tmp_path: Path, test_server: str
) -> Iterator[Dict[str, Any]]:
    """freva-rest with the fake jobgate, a key, an output directory, and
    the registered test tool."""
    from freva_rest.rest import server_config
    from freva_rest.tools.secret import new_key

    script = tmp_path / "tool.py"
    script.write_text(TOOL_SCRIPT)
    idp = mock.AsyncMock(side_effect=lambda jwt, host=None: _idp_token(jwt))
    gate.tokens.clear()
    gate.hold = False
    with (
        mock.patch.multiple(
            server_config,
            jobgate_url=gate.url,
            jobgate_caller_token=CALLER_TOKEN,
            jobgate_token_key=new_key(),
            tools_output_dir=str(tmp_path / "runs" / "{user}" / "{tool}" / "{run}"),
        ),
        mock.patch("freva_rest.auth.auth.idp_token", idp),
    ):
        _clean(test_server)
        admin = rest.mint_token(getuser(), roles=["freva.admin"])
        response = requests.post(
            f"{test_server}/tools/v1/tools",
            json={"manifest": manifest(script)},
            headers=admin["headers"],
            timeout=10,
        )
        assert response.status_code == 201, response.text
        yield {"url": test_server, "admin": admin, "script": script, "tmp": tmp_path}
        _clean(test_server)


def _idp_token(jwt: str) -> Any:
    import jwt as pyjwt

    claims = pyjwt.decode(jwt, options={"verify_signature": False})
    return mock.Mock(access_token=f"idp-{claims['preferred_username']}")


def _clean(url: str) -> None:
    import pymongo

    from freva_rest.rest import server_config

    db = pymongo.MongoClient(server_config.mongo_url)
    for name in db.list_database_names():
        for collection in ("tools", "runs", "run_output", "run_previews"):
            db[name][collection].delete_many({})
    db[server_config.mongo_db]["gateway_tokens"].delete_many({})
    db[server_config.mongo_db]["api_tokens"].delete_many({})


def follow(run_id: str, host: str) -> List[Dict[str, Any]]:
    return list(tools.output(run_id, follow=True, host=host))


def host_of(url: str) -> str:
    return url.removesuffix("/api/freva-nextgen")


def test_catalogue(tools_on: Dict[str, Any]) -> None:
    host = host_of(tools_on["url"])
    url, admin = tools_on["url"], tools_on["admin"]
    found = tools.list_tools(host=host)
    assert [(t["name"], t["version"]) for t in found] == [("tester", "1.0.0")]
    info = tools.tool_info("tester", host=host)
    assert info["versions"] == ["1.0.0"]
    assert set(info["manifest"]["parameters"]) == {"variable", "mode"}
    assert 'mode = "ok"' in tools.config("tester", host=host)

    again = {"manifest": manifest(tools_on["script"])}
    response = requests.post(
        f"{url}/tools/v1/tools", json=again, headers=admin["headers"]
    )
    assert response.status_code == 409
    newer = {"manifest": manifest(tools_on["script"], "1.1.0")}
    response = requests.post(
        f"{url}/tools/v1/tools", json=newer, headers=admin["headers"]
    )
    assert response.status_code == 201
    assert tools.list_tools(host=host)[0]["version"] == "1.1.0"
    hide = requests.patch(
        f"{url}/tools/v1/tools/tester/1.1.0",
        json={"hidden": True},
        headers=admin["headers"],
    )
    assert hide.status_code == 204
    assert tools.list_tools(host=host)[0]["version"] == "1.0.0"

    user = rest.mint_token("janedoe")
    response = requests.post(
        f"{url}/tools/v1/tools", json=newer, headers=user["headers"]
    )
    assert response.status_code == 403
    bad = {"manifest": 'name = "x"\n'}
    response = requests.post(
        f"{url}/tools/v1/tools", json=bad, headers=admin["headers"]
    )
    assert response.status_code == 422
    assert "freva-tool.toml" in response.json()["detail"]


def test_a_run_from_start_to_history(
    tools_on: Dict[str, Any], gate: FakeJobgate
) -> None:
    host = host_of(tools_on["url"])
    run = tools.run_tool("tester", {"variable": "ua"}, caption="first", host=host)
    assert run["status"] in ("queued", "running")
    assert run["searches"]["input_files"]["count"] == 5
    assert gate.requests[-1]["args"][:3] == ["tool", "exec", run["id"]]
    assert "FREVA_RUN_TOKEN" in gate.requests[-1]["environment"]
    assert gate.requests[-1]["cpus"] == 1

    chunks = follow(run["id"], host)
    end = chunks[-1]
    assert end == {"end": True, "status": "completed", "exit_code": 0}, gate.wait(
        list(gate.jobs)[-1]
    )
    text = "".join(c["text"] for c in chunks[:-1])
    assert "tool tester files 5" in text and "on stderr" in text and "done" in text

    done = tools.run_info(run["id"], host=host)
    assert done["status"] == "completed" and done["host"]
    assert Path(done["output_dir"]).is_dir()
    results = {Path(r["path"]).name: r for r in done["results"]}
    assert results["plot.png"]["type"] == "image" and results["plot.png"]["preview"]
    assert results["mean.nc"]["databrowser"]
    assert "added" in (done["databrowser"] or ""), done
    preview = requests.get(
        f"{tools_on['url']}/tools/v1/runs/{run['id']}/results/0/preview",
        headers=rest.mint_token("janedoe")["headers"],
    )
    assert preview.status_code == 200 and preview.headers["content-type"] == "image/png"
    assert len(tools.run_files(run["id"], host=host)["input_files"]) == 5
    assert 'variable = ["ua"]' in tools.run_config(run["id"], host=host)

    # the run token died with the run
    token = gate.requests[-1]["environment"]["FREVA_RUN_TOKEN"]
    response = requests.get(
        f"{tools_on['url']}/tools/v1/runs/{run['id']}/input",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert response.status_code == 401

    changed = tools.change(
        run["id"], caption="renamed", notes="nice", flag="public", host=host
    )
    assert (changed["caption"], changed["flag"]) == ("renamed", "public")
    found = tools.history(text="NICE", host=host)
    assert [r["id"] for r in found["runs"]] == [run["id"]]

    again = tools.rerun(run["id"], {"mode": "fail"}, host=host)
    assert again["rerun_of"] == run["id"] and again["parameters"]["variable"] == ["ua"]
    end = follow(again["id"], host)[-1]
    assert (end["status"], end["exit_code"]) == ("failed", 3)
    assert tools.history(status=["failed"], host=host)["total"] == 1
    assert tools.history(host=host)["total"] == 2

    # someone else sees the public run only
    other = rest.mint_token("someone")
    with mock.patch("freva_client.auth.authenticate", return_value=other):
        seen = tools.history(everyone=True, host=host)
    assert [r["id"] for r in seen["runs"]] == [run["id"]]


def test_cancel_and_the_sweep(tools_on: Dict[str, Any], gate: FakeJobgate) -> None:
    host = host_of(tools_on["url"])
    run = tools.run_tool("tester", {"mode": "sleep"}, host=host)
    for _ in range(100):
        if tools.run_info(run["id"], host=host)["status"] == "running":
            break
        time.sleep(0.2)
    cancelled = tools.cancel(run["id"], host=host)
    assert cancelled["status"] in ("cancelled", "failed", "running")
    for _ in range(50):
        state = tools.run_info(run["id"], host=host)
        if state["status"] == "cancelled":
            break
        _force_refresh(run["id"])
        time.sleep(0.2)
    assert state["status"] == "cancelled", state

    gate.hold = True
    lost = tools.run_tool("tester", {}, host=host)
    assert lost["status"] == "queued"
    gate.vanish(lost["job"]["id"], "out_of_memory")
    _force_refresh(lost["id"])  # what the sweep does: ask jobgate
    state = tools.run_info(lost["id"], host=host)
    assert state["status"] == "out_of_memory"
    assert "without reporting" in state["error"]


def _force_refresh(run_id: str) -> None:
    """Make the run's state old, so the next read asks jobgate."""
    import pymongo

    from freva_rest.rest import server_config

    db = pymongo.MongoClient(server_config.mongo_url)
    for name in db.list_database_names():
        db[name]["runs"].update_one(
            {"_id": run_id},
            {"$set": {"updated_at": datetime(2000, 1, 1, tzinfo=timezone.utc)}},
        )


def test_refusals(tools_on: Dict[str, Any], gate: FakeJobgate) -> None:
    host = host_of(tools_on["url"])
    with pytest.raises(tools.ToolError, match="no files match"):
        tools.run_tool("tester", {"variable": "nothing"}, host=host)
    with pytest.raises(tools.ToolError, match="mode"):
        tools.run_tool("tester", {"mode": "dance"}, host=host)
    with pytest.raises(tools.ToolError, match="unknown resources"):
        tools.run_tool("tester", {}, resources={"gpus": 1}, host=host)
    from freva_rest.rest import server_config

    with mock.patch.object(server_config, "tools_max_files", 2):
        with pytest.raises(tools.ToolError, match="at most 2"):
            tools.run_tool("tester", {}, host=host)
    with mock.patch.object(server_config, "jobgate_url", ""):
        with pytest.raises(tools.ToolError, match="no jobgate"):
            tools.run_tool("tester", {}, host=host)


def test_api_tokens_and_gateway_tokens(
    tools_on: Dict[str, Any], gate: FakeJobgate
) -> None:
    url = tools_on["url"]
    login = rest.mint_token("janedoe")
    gate.max_days = 10
    try:
        response = requests.post(
            f"{url}/auth/v2/tokens",
            json={"name": "jobs", "scopes": ["tools"], "expires_in_days": 60},
            headers=login["headers"],
        )
    finally:
        gate.max_days = 30
    assert response.status_code == 201, response.text
    created = response.json()
    expires = datetime.fromisoformat(created["expires_at"])
    assert (expires - datetime.now(timezone.utc)).days <= 10  # capped by jobgate

    api = {"Authorization": f"Bearer {created['token']}"}
    run = requests.post(f"{url}/tools/v1/tools/tester/runs", json={}, headers=api)
    assert run.status_code == 201, run.text
    follow(run.json()["id"], host_of(url))

    # without the stored gateway token, an API token can't start jobs
    _clean_gateway_tokens()
    response = requests.post(f"{url}/tools/v1/tools/tester/runs", json={}, headers=api)
    assert response.status_code == 409
    assert "log in" in response.json()["detail"]
    broken = tools.history(status=["broken"], host=host_of(url))
    assert broken["total"] == 1


def _clean_gateway_tokens() -> None:
    import pymongo

    from freva_rest.rest import server_config

    db = pymongo.MongoClient(server_config.mongo_url)
    db[server_config.mongo_db]["gateway_tokens"].delete_many({})


def test_output_limit(tools_on: Dict[str, Any]) -> None:
    host = host_of(tools_on["url"])
    from freva_rest.rest import server_config

    with mock.patch.object(server_config, "tools_output_limit", 1):
        run = tools.run_tool("tester", {"mode": "loud"}, host=host)
        chunks = follow(run["id"], host)
    text = "".join(c.get("text", "") for c in chunks)
    assert len(text) <= 1024 * 1024 + 200
    assert "dropped" in text
    assert tools.run_info(run["id"], host=host)["output_truncated"]


def test_cli(tools_on: Dict[str, Any], cli_runner: CliRunner) -> None:
    host = host_of(tools_on["url"])
    result = cli_runner.invoke(cli_app, ["tool", "list", "--host", host])
    assert result.exit_code == 0 and "tester" in result.stdout
    result = cli_runner.invoke(cli_app, ["tool", "show", "tester", "--host", host])
    assert result.exit_code == 0 and "mode (string)" in result.stdout
    result = cli_runner.invoke(
        cli_app, ["tool", "run", "tester", "variable=ua", "--host", host, "-f"]
    )
    assert result.exit_code == 0, result.output
    run_id = result.stdout.splitlines()[0]
    assert "done" in result.stdout
    result = cli_runner.invoke(cli_app, ["tool", "history", "--host", host])
    assert run_id in result.stdout
    result = cli_runner.invoke(
        cli_app, ["tool", "config", run_id, "--run", "--host", host]
    )
    assert 'mode = "ok"' in result.stdout
    config = tools_on["tmp"] / "tester.toml"
    result = cli_runner.invoke(
        cli_app, ["tool", "config", "tester", "-o", str(config), "--host", host]
    )
    assert result.exit_code == 0 and "[parameters]" in config.read_text()
    result = cli_runner.invoke(
        cli_app,
        ["tool", "run", "tester", "--config", str(config), "mode=fail", "--host", host]
        + ["--caption", "from a file", "--json", "--time", "00:05:00"],
    )
    assert result.exit_code == 0, result.output
    failing = json.loads(result.stdout)["id"]
    result = cli_runner.invoke(
        cli_app, ["tool", "output", failing, "-f", "--host", host]
    )
    assert result.exit_code == 3
    result = cli_runner.invoke(cli_app, ["tool", "output", run_id, "--host", host])
    assert "done" in result.stdout
    result = cli_runner.invoke(cli_app, ["tool", "status", run_id, "--host", host])
    assert json.loads(result.stdout)["status"] == "completed"
    result = cli_runner.invoke(
        cli_app,
        ["tool", "edit", run_id, "--flag", "shared", "--share", "bob", "--host", host],
    )
    assert result.exit_code == 0
    assert tools.run_info(run_id, host=host)["shared_with"] == ["bob"]
    result = cli_runner.invoke(
        cli_app, ["tool", "history", "--status", "failed", "--json", "--host", host]
    )
    assert [r["id"] for r in json.loads(result.stdout)["runs"]] == [failing]
    result = cli_runner.invoke(
        cli_app, ["tool", "rerun", failing, "mode=ok", "-f", "--host", host]
    )
    assert result.exit_code == 0 and "done" in result.stdout
    result = cli_runner.invoke(cli_app, ["tool", "cancel", run_id, "--host", host])
    assert result.stdout.strip() == "completed"
    result = cli_runner.invoke(cli_app, ["tool", "list", "--json", "--host", host])
    assert json.loads(result.stdout)[0]["name"] == "tester"
    result = cli_runner.invoke(
        cli_app, ["tool", "show", "tester", "--json", "--host", host]
    )
    assert json.loads(result.stdout)["versions"] == ["1.0.0"]
    result = cli_runner.invoke(cli_app, ["tool", "show", "nope", "--host", host])
    assert result.exit_code == 1


def test_register_from_the_cli(tools_on: Dict[str, Any], cli_runner: CliRunner) -> None:
    host = host_of(tools_on["url"])
    example = (
        Path(__file__).parents[3] / "dev-env" / "tools" / "hello" / "freva-tool.toml"
    )
    with mock.patch("freva_client.auth.authenticate", return_value=tools_on["admin"]):
        result = cli_runner.invoke(
            cli_app, ["tool", "register", str(example), "--host", host]
        )
        assert result.exit_code == 0, result.output
        assert result.stdout.strip() == "hello 0.1.0"
        result = cli_runner.invoke(
            cli_app, ["tool", "register", str(example), "--host", host]
        )
        assert result.exit_code == 1
        result = cli_runner.invoke(
            cli_app, ["tool", "register", str(example), "--replace", "--host", host]
        )
        assert result.exit_code == 0
        result = cli_runner.invoke(
            cli_app, ["tool", "hide", "hello", "0.1.0", "--host", host]
        )
        assert result.exit_code == 0
    assert [t["name"] for t in tools.list_tools(host=host)] == ["tester"]
    with mock.patch("freva_client.auth.authenticate", return_value=tools_on["admin"]):
        cli_runner.invoke(
            cli_app, ["tool", "hide", "hello", "0.1.0", "--show", "--host", host]
        )
    assert [t["name"] for t in tools.list_tools(host=host)] == ["hello", "tester"]


def test_register_relative_paths(tools_on: Dict[str, Any]) -> None:
    host = host_of(tools_on["url"])
    forge_style = manifest(tools_on["script"], "2.0.0").replace(
        f"command = [{json.dumps(sys.executable)}, {json.dumps(str(tools_on['script']))}]",
        'command = ["python", "src/main.py"]\nenvironment = { pixi = "default" }',
    )
    with mock.patch("freva_client.auth.authenticate", return_value=tools_on["admin"]):
        with pytest.raises(tools.ToolError, match="relative paths"):
            tools.register(forge_style, host=host)
        tools.register(
            forge_style,
            host=host,
            root="/work/tools/tester/2.0.0",
            variables={"PROJ_DATA": "/p"},
        )
    run = tools.tool_info("tester", "2.0.0", host=host)["manifest"]["run"]
    assert run["directory"] == "/work/tools/tester/2.0.0"
    assert run["environment"] == {
        "prefix": "/work/tools/tester/2.0.0/.pixi/envs/default",
        "pixi": None,
        "variables": {"PROJ_DATA": "/p"},
    }
