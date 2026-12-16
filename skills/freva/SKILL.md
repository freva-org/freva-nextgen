---
name: freva
description: Search climate data, stream it as Zarr, and run freva's analysis tools as HPC jobs through freva-client (Python, command line) or freva-rest's REST API; also write a tool's freva-tool.toml. Use when code or a task talks to a freva server, freva-client, the databrowser, or freva tools and runs.
---

# Using freva

Freva is a climate-data server (freva-rest) with a client library and
command line (freva-client). Three things it does:

1. **Search** data: the databrowser, by facets (`project`, `variable`,
   `time_frequency`, ...), giving file paths or URIs.
2. **Stream** data: any file the user may read, as Zarr over HTTP.
3. **Run tools**: registered analyses, as HPC jobs; each run is kept in
   the user's history.

The full guide, in one file: https://freva-nextgen.readthedocs.io/en/latest/llms-full.txt
A server's own API reference: `<server>/api/freva-nextgen/help`, its
schema: `<server>/api/freva-nextgen/help/openapi.json`.

## Credentials: always

There is no anonymous access.

- Interactively: `freva-client auth --host <server>` (a browser or device
  login); the library then uses the stored login.
- Scripts and batch jobs: an **API token** (`frvt_...`) with only the
  scopes needed (`search`, `zarr`, `userdata`, `flavours`, `tools`):
  `freva-client auth token create jobs -s search -s tools -e 30`
  (needs a login), then `FREVA_TOKEN=frvt_...` in the job's environment.
  Never print or commit a token.
- REST: `Authorization: Bearer <token>` on every request, under
  `<server>/api/freva-nextgen/`.

## Searching

```python
from freva_client import databrowser
files = list(databrowser(project="cmip6", variable="tas", time_frequency="mon", host=SERVER))
databrowser.metadata_search(project="cmip6", host=SERVER)   # facets and values
```

```console
freva-client databrowser data-search project=cmip6 variable=tas --host SERVER
```

## Running a tool

```console
freva-client tool list
freva-client tool show <tool>                       # parameters and their help
freva-client tool run <tool> key=value key=v2 -f    # -f: follow; exits with the tool's code
freva-client tool history --status failed
freva-client tool output <run> -f
freva-client tool rerun <run> key=new
```

```python
from freva_client import tools
run = tools.run_tool("animator", {"variable": ["tas"]}, resources={"time": "01:00:00"})
for chunk in tools.output(run["id"], follow=True):
    ...  # chunk["text"]; the last one is {"end": True, "status": ..., "exit_code": ...}
```

- Parameters are checked at submit; `databrowser` parameters run their
  search **at submit** (a search without files fails at once; the run
  keeps its file list: `tools.run_files(run_id)`).
- A run is `queued`, `running`, then `completed`/`failed` (exit code) or
  `cancelled`/`timeout`/`out_of_memory`; `broken`: not submitted.
- **409 on submit**: no token at the job gateway. Log in once
  (`freva-client auth`) and run again, or make a new API token with the
  `tools` scope while logged in. Don't retry in a loop.
- REST: `POST /api/freva-nextgen/tools/v1/tools/{name}/runs` with
  `{"parameters": {...}}`; follow `GET .../runs/{id}/output?follow=true`
  (server-sent events: `output`, then `end`; resume with `Last-Event-ID`).

## Writing a tool

A program that reads the JSON whose path is its last argument
(`tool`, `run`, `output_dir`, `parameters`), writes into `output_dir`,
prints for the user, exits 0 on success. Describe it in `freva-tool.toml`:

```toml
name = "animator"
version = "1.0.0"
summary = "Animates a variable."
authors = ["Jane Doe <jane@example.org>"]

[run]
command = ["python", "src/animate.py"]      # a list, no shell; runs in the tool's directory
environment = { pixi = "default" }          # from the tool's pixi.toml

[parameters.variable]
type = "databrowser"                        # string, integer, float, bool, datetime, path, range
search_key = "variable"
search_result = "input_files"               # the tool gets the found files under this name
multiple = true
default = ["tas"]
```

Results: list them in `<output_dir>/freva-results.json`
(`[{"path": "plot.png", "caption": "..."}, {"path": "out.nc",
"databrowser": {"project": "mine"}}]`); `databrowser` adds a data file as
the user's data.

Check and try it locally, without a server (`pip install freva-tool`):
`freva-tool check`, then `freva-tool try key=value --files
input_files='data/*.nc'` (searches don't run locally: give their files).
Share it through freva-forge (a PR to `freva-forge/staged-tools`). An
admin installs it: `freva-client tool install freva-forge/<tool>@<tag>
--into /work/freva/tools`.

## Don'ts

- Don't search inside a tool for what a `databrowser` parameter can
  search at submit: provenance is lost.
- Don't put tokens in tool parameters, manifests or captions.
- Don't poll `GET /runs/{id}` in a tight loop: follow the output stream.
