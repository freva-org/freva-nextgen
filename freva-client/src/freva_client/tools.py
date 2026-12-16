"""Freva's analysis tools: find them, run them, follow and manage the runs.

A **tool** is an analysis registered with the freva server; a **run** is
one execution of a tool, as a job on the HPC system. Every run is kept in
your history, with its parameters, the files its searches found, its
output and its results.

Examples
--------
```python
from freva_client import tools

tools.list_tools()
run = tools.run_tool("animator", {"variable": ["tas"], "fps": 12})
for chunk in tools.output(run["id"], follow=True):
    print(chunk["text"], end="")
```
"""

import json
import time
from typing import Any, Dict, Iterator, List, Mapping, Optional, Sequence, cast

import requests

__all__ = [
    "cancel",
    "change",
    "config",
    "hide",
    "history",
    "list_tools",
    "output",
    "register",
    "rerun",
    "run_config",
    "run_files",
    "run_info",
    "run_tool",
    "tool_info",
]

PATH = "/tools/v1"
TIMEOUT = 60
RECONNECTS = 10
"""How often in a row following a run's output may reconnect."""


class ToolError(ValueError):
    """The server refused a tool request; the message says why."""


def _api(host: Optional[str]) -> tuple[str, Dict[str, str]]:
    """The tool API's url and the headers of your login (or API token)."""
    from .auth import authenticate
    from .utils.databrowser_utils import Config

    api_url = Config(host).api_url
    token = authenticate(host=api_url)
    return api_url + PATH, {"Authorization": f"Bearer {token['access_token']}"}


def _check(response: requests.Response) -> requests.Response:
    if response.ok:
        return response
    try:
        detail = response.json().get("detail", response.text)
    except ValueError:
        detail = response.text
    raise ToolError(f"{response.status_code}: {detail}")


def _call(
    method: str,
    path: str,
    host: Optional[str],
    json_body: Optional[Mapping[str, Any]] = None,
    params: Optional[Mapping[str, Any]] = None,
) -> requests.Response:
    url, headers = _api(host)
    return _check(
        requests.request(
            method,
            url + path,
            json=json_body,
            params=params,
            headers=headers,
            timeout=TIMEOUT,
        )
    )


def list_tools(host: Optional[str] = None) -> List[Dict[str, Any]]:
    """The tools you may run, each in its newest version."""
    return cast(List[Dict[str, Any]], _call("GET", "/tools", host).json())


def tool_info(
    name: str, version: Optional[str] = None, host: Optional[str] = None
) -> Dict[str, Any]:
    """A tool: its manifest (parameters and their help) and versions."""
    params = {"version": version} if version else None
    return cast(
        Dict[str, Any], _call("GET", f"/tools/{name}", host, params=params).json()
    )


def config(name: str, version: Optional[str] = None, host: Optional[str] = None) -> str:
    """A config file (TOML) with the tool's defaults, to edit and run with."""
    params = {"version": version} if version else None
    return _call("GET", f"/tools/{name}/config", host, params=params).text


def register(
    manifest: str,
    source: str = "freva-tool.toml",
    replace: bool = False,
    host: Optional[str] = None,
    root: Optional[str] = None,
    variables: Optional[Mapping[str, str]] = None,
) -> Dict[str, Any]:
    """Admins: register a tool from the text of its manifest
    (``freva-tool.toml``, or a ``pyproject.toml`` with ``[tool.freva.tool]``,
    named by ``source``); ``replace`` overwrites a registered version.

    A manifest with relative paths needs ``root``, where the tool is on the
    HPC system, and gets its environment's ``variables``: see
    [`install`][freva_client.tool_install.install], which does it all."""
    body: Dict[str, Any] = {
        "manifest": manifest,
        "source": source,
        "replace": replace,
        "root": root,
        "variables": dict(variables or {}),
    }
    return cast(Dict[str, Any], _call("POST", "/tools", host, body).json())


def hide(
    name: str, version: str, hidden: bool = True, host: Optional[str] = None
) -> None:
    """Admins: hide a version of a tool from users (``hidden=False``: show it)."""
    _call("PATCH", f"/tools/{name}/{version}", host, {"hidden": hidden})


def run_tool(
    name: str,
    parameters: Optional[Mapping[str, Any]] = None,
    *,
    config_file: Optional[str] = None,
    version: Optional[str] = None,
    resources: Optional[Mapping[str, Any]] = None,
    caption: str = "",
    host: Optional[str] = None,
) -> Dict[str, Any]:
    """Run a tool as a job; the new run.

    Parameters
    ----------
    name: str
        The tool.
    parameters: dict, optional
        Values of its parameters; defaults fill the rest.
    config_file: str, optional
        The text of a config file (see [`config`][freva_client.tools.config]);
        ``parameters`` win over it.
    version: str, optional
        Which version; default: the newest.
    resources: dict, optional
        ``cpus``, ``mem`` (``"8G"``), ``time`` (``"02:00:00"``) instead of the
        tool's defaults.
    caption: str
        A caption for the history.
    host: str, optional
        The freva server; default: from the configuration.
    """
    body = {
        "parameters": dict(parameters or {}),
        "config": config_file,
        "version": version,
        "resources": dict(resources or {}),
        "caption": caption,
    }
    return cast(Dict[str, Any], _call("POST", f"/tools/{name}/runs", host, body).json())


def history(
    *,
    tool: Optional[str] = None,
    status: Sequence[str] = (),
    flag: Sequence[str] = (),
    text: Optional[str] = None,
    since: Optional[str] = None,
    until: Optional[str] = None,
    owner: Optional[str] = None,
    everyone: bool = False,
    limit: int = 50,
    skip: int = 0,
    host: Optional[str] = None,
) -> Dict[str, Any]:
    """Your runs, newest first: ``{"total": n, "runs": [...]}``.

    ``everyone`` adds runs shared with you and public ones; ``owner``
    shows someone else's (admins: all of them, others: the shared and
    public ones). ``since`` and ``until`` are ISO dates.
    """
    params: Dict[str, Any] = {
        "tool": tool,
        "status": list(status),
        "flag": list(flag),
        "text": text,
        "since": since,
        "until": until,
        "owner": owner,
        "everyone": everyone,
        "limit": limit,
        "skip": skip,
    }
    params = {k: v for k, v in params.items() if v not in (None, [])}
    return cast(Dict[str, Any], _call("GET", "/runs", host, params=params).json())


def run_info(run_id: str, host: Optional[str] = None) -> Dict[str, Any]:
    """A run: its state, parameters and results."""
    return cast(Dict[str, Any], _call("GET", f"/runs/{run_id}", host).json())


def run_files(run_id: str, host: Optional[str] = None) -> Dict[str, List[str]]:
    """The files each of the run's searches found."""
    return cast(
        Dict[str, List[str]], _call("GET", f"/runs/{run_id}/files", host).json()
    )


def run_config(run_id: str, host: Optional[str] = None) -> str:
    """The run's parameters as a config file (TOML)."""
    return _call("GET", f"/runs/{run_id}/config", host).text


def cancel(run_id: str, host: Optional[str] = None) -> Dict[str, Any]:
    """Cancel a run's job."""
    return cast(Dict[str, Any], _call("DELETE", f"/runs/{run_id}", host).json())


def change(
    run_id: str,
    *,
    caption: Optional[str] = None,
    notes: Optional[str] = None,
    flag: Optional[str] = None,
    shared_with: Optional[Sequence[str]] = None,
    follow: Optional[bool] = None,
    host: Optional[str] = None,
) -> Dict[str, Any]:
    """Change a run's caption, notes, flag (private, shared, public,
    deleted), who it is shared with, or whether you follow it."""
    body = {
        "caption": caption,
        "notes": notes,
        "flag": flag,
        "shared_with": list(shared_with) if shared_with is not None else None,
        "follow": follow,
    }
    body = {k: v for k, v in body.items() if v is not None}
    return cast(Dict[str, Any], _call("PATCH", f"/runs/{run_id}", host, body).json())


def rerun(
    run_id: str,
    parameters: Optional[Mapping[str, Any]] = None,
    *,
    resources: Optional[Mapping[str, Any]] = None,
    caption: Optional[str] = None,
    host: Optional[str] = None,
) -> Dict[str, Any]:
    """Run the same tool version again with the run's parameters, changed
    by ``parameters``; the new run."""
    body = {
        "parameters": dict(parameters or {}),
        "resources": dict(resources or {}),
        "caption": caption,
    }
    return cast(
        Dict[str, Any], _call("POST", f"/runs/{run_id}/rerun", host, body).json()
    )


def parse_events(lines: Iterator[str]) -> Iterator[Dict[str, Any]]:
    """Server-sent events as ``{"event": ..., "id": ..., "data": ...}``."""
    event: Dict[str, Any] = {}
    data: List[str] = []
    for line in lines:
        if line == "":
            if data:
                event["data"] = json.loads("\n".join(data))
                event.setdefault("event", "message")
                yield event
            event, data = {}, []
        elif line.startswith(":"):
            continue
        else:
            field, _, value = line.partition(":")
            value = value[1:] if value.startswith(" ") else value
            if field == "data":
                data.append(value)
            elif field in ("event", "id"):
                event[field] = value


def output(
    run_id: str,
    follow: bool = False,
    after: int = -1,
    host: Optional[str] = None,
) -> Iterator[Dict[str, Any]]:
    """The run's output, chunk by chunk (``seq``, ``time``, ``stream``,
    ``text``); with ``follow`` until the run ends. The last item of a
    followed run is ``{"end": True, "status": ..., "exit_code": ...}``."""
    url, headers = _api(host)
    if not follow:
        while True:
            page = _check(
                requests.get(
                    f"{url}/runs/{run_id}/output",
                    params={"after": after},
                    headers=headers,
                    timeout=TIMEOUT,
                )
            ).json()
            yield from page["chunks"]
            if not page["chunks"]:
                return
            after = page["next"]
    failures = 0
    while True:
        try:
            with requests.get(
                f"{url}/runs/{run_id}/output",
                params={"after": after, "follow": True},
                headers={**headers, "Accept": "text/event-stream"},
                stream=True,
                timeout=(TIMEOUT, 300),
            ) as response:
                _check(response)
                lines = response.iter_lines(decode_unicode=True)
                texts = (
                    line.decode() if isinstance(line, bytes) else (line or "")
                    for line in lines
                )
                for event in parse_events(texts):
                    failures = 0
                    if event["event"] == "output":
                        after = int(event["data"]["seq"])
                        yield event["data"]
                    elif event["event"] == "end":
                        yield {"end": True, **event["data"]}
                        return
        except (requests.ConnectionError, requests.Timeout):
            failures += 1  # resume after the last chunk
            if failures > RECONNECTS:
                raise
            time.sleep(min(2**failures, 30))
