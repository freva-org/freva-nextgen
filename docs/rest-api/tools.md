# The tool API

Under `/api/freva-nextgen/tools/v1`. Every field is in the
[API reference](../reference/index.html) (tags *Tools* and *Tools: jobs*).

## Users (scope `tools`)

| Endpoint | What |
|---|---|
| `GET /tools` | the tools, each in its newest version (`?hidden=true`: admins) |
| `GET /tools/{name}` | a tool's manifest and versions (`?version=`) |
| `GET /tools/{name}/config` | a config file (TOML) with the defaults |
| `POST /tools/{name}/runs` | run it: `parameters`, `config`, `version`, `resources`, `caption` |
| `GET /runs` | the history: `tool`, `status`, `flag`, `text`, `since`, `until`, `owner`, `everyone`, `limit`, `skip` |
| `GET /runs/{id}` | a run |
| `GET /runs/{id}/files` | the files its searches found |
| `GET /runs/{id}/config` | its parameters as a config file |
| `GET /runs/{id}/output` | its output; `?follow=true`: server-sent events |
| `GET /runs/{id}/results/{n}/preview` | a result's preview image |
| `PATCH /runs/{id}` | `caption`, `notes`, `flag`, `shared_with`, `follow` |
| `POST /runs/{id}/rerun` | the same tool version again, with changes |
| `DELETE /runs/{id}` | cancel |

Running needs a token at the job gateway: a login gets it (and renews it);
with an API token and none stored, `POST .../runs` answers 409.

```console
curl -X POST "$FREVA/api/freva-nextgen/tools/v1/tools/animator/runs" \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"parameters": {"variable": ["tas"], "fps": 12}, "caption": "test"}'
```

### Following a run

`GET /runs/{id}/output?follow=true` streams server-sent events: `output`
(`seq`, `time`, `stream`: stdout, stderr or freva, `text`) with the
`seq` as event id, then one `end` (`status`, `exit_code`). Reconnect with
`Last-Event-ID` (or `?after=<seq>`) to go on where it broke off. Without
`follow`: a page of `chunks`, the `next` seq to ask after, and `final`.

## Admins (scope `admin`)

| Endpoint | What |
|---|---|
| `POST /tools` | register: `manifest` (the file's text), `source` (`freva-tool.toml` or `pyproject.toml`), `replace`; `root` (where it is installed) and `variables` for a manifest with relative paths |
| `PATCH /tools/{name}/{version}` | `{"hidden": true}` hides a version |

## Jobs (the run token)

`freva-client tool exec` uses these with `FREVA_RUN_TOKEN`
(`frt_<run>_...`): good for its own run, until the job's time limit (plus
the time it may wait in the queue), or until the run ends.

| Endpoint | What |
|---|---|
| `GET /runs/{id}/input` | the job input, the command, its directory and environment |
| `POST /runs/{id}/start` | `host`, `output_dir` |
| `POST /runs/{id}/output` | `chunks` in order; sent again: ignored |
| `POST /runs/{id}/results` | the result files |
| `PUT /runs/{id}/results/{n}/preview` | an image (PNG, JPEG, GIF, WebP; 2 MB) |
| `POST /runs/{id}/databrowser` | `user_metadata` and `facets`, added as the owner's user data |
| `POST /runs/{id}/end` | `exit_code`, `signal`; the token stops working |
