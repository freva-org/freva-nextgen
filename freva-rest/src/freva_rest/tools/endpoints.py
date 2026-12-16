"""The tool API: ``/api/freva-nextgen/tools/v1``.

Three kinds of callers:

- **Users** (scope ``tools``): the catalogue, running tools, the history.
- **Admins** (scope ``admin``): registering and hiding tools.
- **Jobs** (a run token, ``frt_...``, good for its own run only): the job
  input, the output, results, data for the databrowser, the end.
"""

import asyncio
import json
from datetime import datetime, timezone
from typing import Annotated, Any, AsyncIterator, Dict, List, Literal, Optional

from fastapi import Depends, HTTPException, Path, Query, Request, status
from fastapi.responses import (
    JSONResponse,
    PlainTextResponse,
    Response,
    StreamingResponse,
)
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field

from freva_tool.inputs import dump_config, load_config
from freva_tool.manifest import (
    FILE_NAME,
    Manifest,
    ManifestError,
    is_resolved,
    parse_manifest,
    resolve,
)

from ..context import Access, ProjectContext, project_context, require
from ..logger import logger
from ..projects.access import ADMIN, TOOLS
from ..rest import app
from .runs import (
    ACTIVE,
    FLAGS,
    STATUSES,
    HistoryFilter,
    Viewer,
    check_flag_change,
    history_query,
    is_run_token,
    may_change,
    may_read,
    run_of_token,
    token_matches,
)
from .service import (
    ToolsError,
    cancel_run,
    job_document,
    refresh_run,
    submit_run,
)
from .store import RunStore, ToolExists, ToolStore

PREFIX = "/api/freva-nextgen/tools/v1"
TAG = "Tools"
TAG_JOBS = "Tools: jobs"
PREVIEW_TYPES = frozenset({"image/png", "image/jpeg", "image/gif", "image/webp"})
PREVIEW_MAX_BYTES = 2 * 1024 * 1024

tools_access = require(TOOLS)
admin_access = require(ADMIN)


@app.exception_handler(ToolsError)
async def tools_error(request: Request, error: ToolsError) -> JSONResponse:
    """A tool request that couldn't be done."""
    return JSONResponse(status_code=error.status, content={"detail": error.detail})


# ---------------------------------------------------------------------------
# Models
# ---------------------------------------------------------------------------


class ToolSummary(BaseModel):
    """A tool in the catalogue: its newest version."""

    name: str
    version: str
    title: Optional[str]
    summary: str
    hidden: bool


class ToolDetail(ToolSummary):
    """A version of a tool, with its manifest."""

    manifest: Dict[str, Any] = Field(description="The manifest, as stored.")
    versions: List[str] = Field(description="Every version, newest first.")
    registered_by: str
    registered_at: datetime


class ToolRegistration(BaseModel):
    """A manifest to register."""

    manifest: Annotated[
        str,
        Field(description="The text of a freva-tool.toml or a pyproject.toml."),
    ]
    source: Annotated[
        str,
        Field(description="Its file name: freva-tool.toml or pyproject.toml."),
    ] = FILE_NAME
    replace: Annotated[
        bool, Field(description="Overwrite this version if it is registered.")
    ] = False
    root: Annotated[
        Optional[str],
        Field(
            description=(
                "Where the tool is installed on the HPC system (absolute): "
                "the manifest's relative paths are resolved against it."
            )
        ),
    ] = None
    variables: Annotated[
        Dict[str, str],
        Field(description="Set when the tool runs (its environment's activation)."),
    ] = {}


class ToolVisibility(BaseModel):
    """Hide a version from users, or show it again."""

    hidden: bool


class RunRequest(BaseModel):
    """A run of a tool."""

    parameters: Annotated[
        Dict[str, Any],
        Field(description="The parameters' values; defaults fill the rest."),
    ] = {}
    config: Annotated[
        Optional[str],
        Field(description="A config file (TOML); parameters given win over it."),
    ] = None
    version: Annotated[
        Optional[str], Field(description="Which version; default: the newest.")
    ] = None
    resources: Annotated[
        Dict[str, Any],
        Field(description="cpus, mem, time: instead of the tool's defaults."),
    ] = {}
    caption: str = ""


class RerunRequest(BaseModel):
    """Run a tool again as an earlier run did, with changes."""

    parameters: Dict[str, Any] = {}
    resources: Dict[str, Any] = {}
    caption: Optional[str] = None


class RunChange(BaseModel):
    """What a user may change of a run."""

    caption: Optional[str] = None
    notes: Optional[str] = None
    flag: Optional[Literal["private", "shared", "public", "deleted"]] = None
    shared_with: Optional[List[str]] = None
    follow: Optional[bool] = None


class SearchInfo(BaseModel):
    """A search a run made at submit."""

    facets: Dict[str, List[str]]
    count: int


class ResultInfo(BaseModel):
    """A file a run made."""

    path: str
    type: str = "other"
    caption: str = ""
    size: Optional[int] = None
    preview: bool = False
    databrowser: bool = False


class RunInfo(BaseModel):
    """A run, as the history shows it."""

    id: str
    tool: Dict[str, str]
    project: str
    owner: str
    status: str
    parameters: Dict[str, Any]
    searches: Dict[str, SearchInfo]
    resources: Dict[str, Any]
    output_dir: str
    host: Optional[str] = None
    job: Optional[Dict[str, str]] = None
    caption: str
    notes: str
    flag: str
    shared_with: List[str]
    follow: bool
    results: List[ResultInfo]
    databrowser: Optional[str] = None
    output_truncated: bool
    exit_code: Optional[int] = None
    error: Optional[str] = None
    rerun_of: Optional[str] = None
    created_at: datetime
    started_at: Optional[datetime] = None
    ended_at: Optional[datetime] = None
    updated_at: datetime


class RunList(BaseModel):
    """A page of the history."""

    total: int
    runs: List[RunInfo]


class OutputChunk(BaseModel):
    """A piece of a run's output."""

    seq: Annotated[int, Field(ge=0, description="Counts up from 0 per run.")]
    time: datetime
    stream: Literal["stdout", "stderr", "freva"]
    text: Annotated[str, Field(max_length=1024 * 1024)]


class OutputPage(BaseModel):
    """Output after a point, and whether more can come."""

    chunks: List[OutputChunk]
    next: int = Field(description="Ask for output after this seq next.")
    final: bool = Field(description="The run has ended: no more output comes.")


class JobStart(BaseModel):
    """The job has started."""

    host: str
    output_dir: str


class JobOutput(BaseModel):
    """Output of the job."""

    chunks: List[OutputChunk]


class JobResults(BaseModel):
    """The files the run made."""

    results: Annotated[List[ResultInfo], Field(max_length=10000)]


class JobData(BaseModel):
    """Results for the databrowser: the metadata of each file."""

    user_metadata: List[Dict[str, Any]]
    facets: Dict[str, str] = {}


class JobEnd(BaseModel):
    """The job has ended."""

    exit_code: int
    signal: Optional[str] = Field(
        default=None, description="The signal that ended the tool, if one did."
    )


def summary(doc: Dict[str, Any]) -> ToolSummary:
    """The catalogue's view of a tool document."""
    manifest = doc["manifest"]
    return ToolSummary(
        name=doc["name"],
        version=doc["version"],
        title=manifest.get("title"),
        summary=manifest["summary"],
        hidden=doc["hidden"],
    )


def run_info(run: Dict[str, Any]) -> RunInfo:
    """The public view of a run document (no token, no file lists)."""
    return RunInfo(
        id=run["_id"],
        searches={
            name: SearchInfo(facets=s["facets"], count=len(s["files"]))
            for name, s in run["searches"].items()
        },
        **{
            key: run[key]
            for key in RunInfo.model_fields
            if key not in ("id", "searches") and key in run
        },
    )


# ---------------------------------------------------------------------------
# The catalogue
# ---------------------------------------------------------------------------


@app.get(f"{PREFIX}/tools", tags=[TAG], response_model=List[ToolSummary])
async def list_tools(
    access: Access = Depends(tools_access),
    hidden: Annotated[bool, Query(description="Admins: hidden ones too.")] = False,
) -> List[ToolSummary]:
    """The tools of this project, each in its newest version."""
    docs = await ToolStore(access.ctx.mongo_db).latest(hidden and access.admin)
    return [summary(doc) for doc in docs]


async def _tool(
    access: Access, name: str, version: Optional[str] = None
) -> Dict[str, Any]:
    doc = await ToolStore(access.ctx.mongo_db).get(name, version, hidden=access.admin)
    if doc is None:
        what = f"{name} {version}" if version else name
        raise HTTPException(status_code=404, detail=f"No tool {what}.")
    return doc


@app.get(f"{PREFIX}/tools/{{name}}", tags=[TAG], response_model=ToolDetail)
async def get_tool(
    name: Annotated[str, Path(description="The tool's name.")],
    version: Annotated[Optional[str], Query(description="Default: newest.")] = None,
    access: Access = Depends(tools_access),
) -> ToolDetail:
    """A tool: its manifest (parameters, help) and its versions."""
    doc = await _tool(access, name, version)
    versions = await ToolStore(access.ctx.mongo_db).versions(name, access.admin)
    return ToolDetail(
        **summary(doc).model_dump(),
        manifest=doc["manifest"],
        versions=[v["version"] for v in versions],
        registered_by=doc["registered_by"],
        registered_at=doc["registered_at"],
    )


@app.get(
    f"{PREFIX}/tools/{{name}}/config",
    tags=[TAG],
    response_class=PlainTextResponse,
)
async def tool_config(
    name: Annotated[str, Path(description="The tool's name.")],
    version: Annotated[Optional[str], Query(description="Default: newest.")] = None,
    access: Access = Depends(tools_access),
) -> PlainTextResponse:
    """A config file (TOML) with the tool's defaults and help, to edit and
    run with."""
    doc = await _tool(access, name, version)
    text = dump_config(Manifest.model_validate(doc["manifest"]))
    return PlainTextResponse(text, media_type="application/toml")


@app.post(
    f"{PREFIX}/tools",
    tags=[TAG],
    status_code=status.HTTP_201_CREATED,
    response_model=ToolDetail,
    responses={
        409: {"description": "Registered already."},
        422: {"description": "Invalid manifest."},
    },
)
async def register_tool(
    body: ToolRegistration, access: Access = Depends(admin_access)
) -> ToolDetail:
    """Admins: register a tool from its manifest.

    A manifest with relative paths (a tool from freva-forge) needs the
    ``root`` it is installed at; ``freva-client tool install`` does both.
    The paths must exist on the HPC system; they are not checked here.
    """
    try:
        manifest = parse_manifest(body.manifest, body.source)
        if body.root is not None:
            manifest = resolve(manifest, body.root, body.variables)
    except (ManifestError, ValueError) as error:
        raise HTTPException(status_code=422, detail=str(error)) from None
    if not is_resolved(manifest):
        raise HTTPException(
            status_code=422,
            detail=(
                "The manifest has relative paths: give the root it is installed "
                "at, or install it with freva-client tool install."
            ),
        )
    store = ToolStore(access.ctx.mongo_db)
    try:
        await store.register(
            manifest, body.manifest, body.source, access.principal.name, body.replace
        )
    except ToolExists as error:
        raise HTTPException(
            status_code=409,
            detail=f"{error} is registered: give a new version, or replace it.",
        ) from None
    return await get_tool(manifest.name, manifest.version, access)


@app.patch(
    f"{PREFIX}/tools/{{name}}/{{version}}",
    tags=[TAG],
    status_code=status.HTTP_204_NO_CONTENT,
)
async def hide_tool(
    name: str,
    version: str,
    body: ToolVisibility,
    access: Access = Depends(admin_access),
) -> None:
    """Admins: hide a version of a tool from users (or show it again)."""
    if not await ToolStore(access.ctx.mongo_db).set_hidden(name, version, body.hidden):
        raise HTTPException(status_code=404, detail=f"No tool {name} {version}.")


# ---------------------------------------------------------------------------
# Runs
# ---------------------------------------------------------------------------


@app.post(
    f"{PREFIX}/tools/{{name}}/runs",
    tags=[TAG],
    status_code=status.HTTP_201_CREATED,
    response_model=RunInfo,
    responses={
        409: {"description": "No jobgate token: log in."},
        422: {
            "description": "Invalid parameters; a search finds no or too many files."
        },
        502: {"description": "jobgate refused."},
        503: {"description": "This server runs no tools."},
    },
)
async def run_tool(
    name: Annotated[str, Path(description="The tool's name.")],
    body: RunRequest,
    access: Access = Depends(tools_access),
) -> RunInfo:
    """Run a tool as an HPC job.

    The parameters are checked, the searches of ``databrowser`` parameters
    run now (their files are part of the run), and the job is submitted.
    Follow it with ``GET /runs/{id}/output``.
    """
    tool = await _tool(access, name, body.version)
    given: Dict[str, Any] = {}
    if body.config:
        try:
            given = load_config(body.config)
        except ValueError as error:
            raise HTTPException(status_code=422, detail=str(error)) from None
    given.update(body.parameters)
    run = await submit_run(access, tool, given, body.resources, body.caption)
    return run_info(run)


def _viewer(access: Access) -> Viewer:
    return Viewer(access.principal.name, access.admin)


async def _run(access: Access, run_id: str, change: bool = False) -> Dict[str, Any]:
    runs = RunStore(access.ctx.mongo_db)
    run = await runs.get(run_id)
    viewer = _viewer(access)
    if run is None or not may_read(run, viewer):
        raise HTTPException(status_code=404, detail=f"No run {run_id}.")
    if change and not may_change(run, viewer):
        raise HTTPException(status_code=403, detail="Only its owner may change a run.")
    return await refresh_run(access.ctx.config, runs, run)


@app.get(f"{PREFIX}/runs", tags=[TAG], response_model=RunList)
async def list_runs(
    access: Access = Depends(tools_access),
    tool: Annotated[Optional[str], Query(description="Only this tool.")] = None,
    run_status: Annotated[
        List[str], Query(alias="status", description=f"Any of: {', '.join(STATUSES)}.")
    ] = [],
    flag: Annotated[
        List[str],
        Query(description=f"Any of: {', '.join(FLAGS)}. Default: all but deleted."),
    ] = [],
    text: Annotated[Optional[str], Query(description="In caption or notes.")] = None,
    since: Annotated[Optional[datetime], Query(description="Created since.")] = None,
    until: Annotated[Optional[datetime], Query(description="Created before.")] = None,
    owner: Annotated[Optional[str], Query(description="Someone else's runs.")] = None,
    everyone: Annotated[
        bool, Query(description="Runs shared with you and public ones too.")
    ] = False,
    limit: Annotated[int, Query(ge=1, le=1000)] = 50,
    skip: Annotated[int, Query(ge=0)] = 0,
) -> RunList:
    """The history: your runs, newest first; with filters."""
    wanted = HistoryFilter(
        tool=tool,
        status=frozenset(run_status),
        flag=frozenset(flag),
        text=text,
        since=since,
        until=until,
        owner=owner,
        everyone=everyone,
    )
    query = history_query(_viewer(access), wanted)
    runs = RunStore(access.ctx.mongo_db)
    found = await runs.find(query, limit, skip)
    return RunList(total=await runs.count(query), runs=[run_info(r) for r in found])


@app.get(f"{PREFIX}/runs/{{run_id}}", tags=[TAG], response_model=RunInfo)
async def get_run(run_id: str, access: Access = Depends(tools_access)) -> RunInfo:
    """A run: its state, parameters, results."""
    return run_info(await _run(access, run_id))


@app.get(f"{PREFIX}/runs/{{run_id}}/files", tags=[TAG])
async def run_files(
    run_id: str, access: Access = Depends(tools_access)
) -> Dict[str, List[str]]:
    """The files each search of the run found, as the run got them."""
    run = await _run(access, run_id)
    return {name: s["files"] for name, s in run["searches"].items()}


@app.get(
    f"{PREFIX}/runs/{{run_id}}/config", tags=[TAG], response_class=PlainTextResponse
)
async def run_config(
    run_id: str, access: Access = Depends(tools_access)
) -> PlainTextResponse:
    """The run's parameters as a config file (TOML), to run again with."""
    run = await _run(access, run_id)
    tool = await ToolStore(access.ctx.mongo_db).get(
        run["tool"]["name"], run["tool"]["version"], hidden=True
    )
    if tool is None:
        raise HTTPException(status_code=404, detail="The run's tool is gone.")
    manifest = Manifest.model_validate(tool["manifest"])
    return PlainTextResponse(
        dump_config(manifest, run["parameters"]), media_type="application/toml"
    )


@app.patch(f"{PREFIX}/runs/{{run_id}}", tags=[TAG], response_model=RunInfo)
async def change_run(
    run_id: str, body: RunChange, access: Access = Depends(tools_access)
) -> RunInfo:
    """Change a run's caption, notes, flag, sharing or follow."""
    await _run(access, run_id, change=True)
    problem = check_flag_change(body.flag, body.shared_with)
    if problem:
        raise HTTPException(status_code=422, detail=problem)
    changes = body.model_dump(exclude_none=True)
    run = await RunStore(access.ctx.mongo_db).update(run_id, changes)
    if run is None:
        raise HTTPException(status_code=404, detail=f"No run {run_id}.")
    return run_info(run)


@app.delete(
    f"{PREFIX}/runs/{{run_id}}",
    tags=[TAG],
    status_code=status.HTTP_202_ACCEPTED,
    response_model=RunInfo,
)
async def cancel(run_id: str, access: Access = Depends(tools_access)) -> RunInfo:
    """Cancel a run's job. Its state follows once the job has ended."""
    run = await _run(access, run_id, change=True)
    runs = RunStore(access.ctx.mongo_db)
    return run_info(await cancel_run(access.ctx.config, runs, run, access))


@app.post(
    f"{PREFIX}/runs/{{run_id}}/rerun",
    tags=[TAG],
    status_code=status.HTTP_201_CREATED,
    response_model=RunInfo,
)
async def rerun(
    run_id: str, body: RerunRequest, access: Access = Depends(tools_access)
) -> RunInfo:
    """Run the same tool version again with the run's parameters (and
    the changes given). Searches run again."""
    old = await _run(access, run_id)
    tool = await ToolStore(access.ctx.mongo_db).get(
        old["tool"]["name"], old["tool"]["version"], hidden=access.admin
    )
    if tool is None:
        raise HTTPException(status_code=404, detail="The run's tool version is gone.")
    given = {**old["parameters"], **body.parameters}
    requested = {**old["resources"], **body.resources}
    caption = old["caption"] if body.caption is None else body.caption
    run = await submit_run(access, tool, given, requested, caption, rerun_of=run_id)
    return run_info(run)


def _sse(event: str, data: Any, seq: Optional[int] = None) -> str:
    head = f"id: {seq}\n" if seq is not None else ""
    return f"{head}event: {event}\ndata: {json.dumps(data, default=str)}\n\n"


@app.get(
    f"{PREFIX}/runs/{{run_id}}/output",
    tags=[TAG],
    response_model=OutputPage,
    responses={200: {"content": {"text/event-stream": {}}}},
)
async def run_output(
    request: Request,
    run_id: str,
    access: Access = Depends(tools_access),
    after: Annotated[int, Query(ge=-1, description="Output after this seq.")] = -1,
    follow: Annotated[
        bool,
        Query(description="Stream as server-sent events until the run ends."),
    ] = False,
) -> Any:
    """The run's output (stdout, stderr); with ``follow`` as server-sent
    events (``output``, then ``end``), resumable with ``Last-Event-ID``."""
    run = await _run(access, run_id)
    runs = RunStore(access.ctx.mongo_db)
    if not follow:
        chunks = await runs.output_after(run_id, after)
        nxt = chunks[-1]["seq"] if chunks else after
        return OutputPage(
            chunks=[OutputChunk(**c) for c in chunks],
            next=nxt,
            final=run["status"] not in ACTIVE,
        )
    last = request.headers.get("last-event-id", "")
    start = int(last) if last.lstrip("-").isdigit() else after
    config = access.ctx.config

    async def events() -> AsyncIterator[str]:
        position, current = start, run
        while True:
            chunks = await runs.output_after(run_id, position)
            for chunk in chunks:
                position = chunk["seq"]
                yield _sse("output", chunk, position)
            if chunks:
                continue
            if current["status"] not in ACTIVE:
                yield _sse(
                    "end",
                    {
                        "status": current["status"],
                        "exit_code": current.get("exit_code"),
                    },
                )
                return
            if await request.is_disconnected():
                return
            await asyncio.sleep(1)
            current = await refresh_run(config, runs, await runs.get(run_id) or current)

    return StreamingResponse(events(), media_type="text/event-stream")


@app.get(f"{PREFIX}/runs/{{run_id}}/results/{{index}}/preview", tags=[TAG])
async def result_preview(
    run_id: str, index: int, access: Access = Depends(tools_access)
) -> Response:
    """The preview image of a result."""
    await _run(access, run_id)
    preview = await RunStore(access.ctx.mongo_db).preview(run_id, index)
    if preview is None:
        raise HTTPException(status_code=404, detail="No preview.")
    return Response(content=bytes(preview["data"]), media_type=preview["type"])


# ---------------------------------------------------------------------------
# Jobs: with the run token
# ---------------------------------------------------------------------------

_bearer = HTTPBearer(auto_error=False, description="The run token (frt_...)")


async def job_run(
    run_id: str,
    ctx: ProjectContext = Depends(project_context),
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(_bearer),
) -> Dict[str, Any]:
    """The run of the job calling, by its run token."""
    token = credentials.credentials if credentials else ""
    if not is_run_token(token) or run_of_token(token) != run_id:
        raise HTTPException(status_code=401, detail="This needs the run's token.")
    run = await RunStore(ctx.mongo_db).get(run_id)
    now = datetime.now(timezone.utc)
    if (
        run is None
        or not token_matches(token, run.get("token_hash"))
        or run["token_expires"] < now
    ):
        raise HTTPException(status_code=401, detail="Invalid or expired run token.")
    return {**run, "_ctx": ctx}


def _runs(run: Dict[str, Any]) -> RunStore:
    return RunStore(run["_ctx"].mongo_db)


@app.get(f"{PREFIX}/runs/{{run_id}}/input", tags=[TAG_JOBS])
async def job_input_of(run: Dict[str, Any] = Depends(job_run)) -> Dict[str, Any]:
    """The job input and how to start the tool."""
    tool = await ToolStore(run["_ctx"].mongo_db).get(
        run["tool"]["name"], run["tool"]["version"], hidden=True
    )
    if tool is None:
        raise HTTPException(status_code=404, detail="The run's tool is gone.")
    return job_document(run, tool)


@app.post(f"{PREFIX}/runs/{{run_id}}/start", tags=[TAG_JOBS], status_code=204)
async def job_start(body: JobStart, run: Dict[str, Any] = Depends(job_run)) -> None:
    """The job has started the tool."""
    await _runs(run).update(
        run["_id"],
        {
            "status": "running",
            "host": body.host,
            "output_dir": body.output_dir,
            "started_at": datetime.now(timezone.utc),
        },
        when={"status": {"$in": ["submitting", "queued", "running"]}},
    )


@app.post(f"{PREFIX}/runs/{{run_id}}/output", tags=[TAG_JOBS], status_code=204)
async def job_output(body: JobOutput, run: Dict[str, Any] = Depends(job_run)) -> None:
    """Output of the tool, in order; chunks sent again are ignored. Beyond
    the server's limit, output is dropped (with a note)."""
    if run.get("output_truncated"):
        return
    limit = run["_ctx"].config.tools_output_limit * 1024 * 1024
    last = run.get("last_seq", -1)
    used = run.get("output_bytes", 0)
    keep: List[Dict[str, Any]] = []
    truncated = False
    for chunk in sorted(body.chunks, key=lambda c: c.seq):
        if chunk.seq <= last:
            continue
        size = len(chunk.text.encode())
        if used + size > limit:
            keep.append(
                {
                    "seq": chunk.seq,
                    "time": chunk.time,
                    "stream": "freva",
                    "text": f"[freva: output beyond {limit >> 20} MB dropped]\n",
                }
            )
            truncated = True
            break
        used += size
        keep.append(chunk.model_dump())
    if not keep:
        return
    runs = _runs(run)
    await runs.add_output(run["_id"], keep)
    await runs.update(
        run["_id"],
        {
            "last_seq": keep[-1]["seq"],
            "output_bytes": used,
            "output_truncated": truncated,
        },
    )


@app.post(f"{PREFIX}/runs/{{run_id}}/results", tags=[TAG_JOBS], status_code=204)
async def job_results(body: JobResults, run: Dict[str, Any] = Depends(job_run)) -> None:
    """The files the run made (replaces what was reported before)."""
    await _runs(run).update(
        run["_id"], {"results": [r.model_dump() for r in body.results]}
    )


@app.put(
    f"{PREFIX}/runs/{{run_id}}/results/{{index}}/preview",
    tags=[TAG_JOBS],
    status_code=204,
)
async def job_preview(
    request: Request, index: int, run: Dict[str, Any] = Depends(job_run)
) -> None:
    """A preview image of result ``index`` (PNG, JPEG, GIF, WebP; 2 MB)."""
    media_type = request.headers.get("content-type", "").split(";")[0].strip()
    if media_type not in PREVIEW_TYPES:
        raise HTTPException(
            status_code=415, detail=f"Previews are {', '.join(sorted(PREVIEW_TYPES))}."
        )
    data = await request.body()
    if len(data) > PREVIEW_MAX_BYTES:
        raise HTTPException(status_code=413, detail="Previews are at most 2 MB.")
    if not 0 <= index < len(run.get("results", [])):
        raise HTTPException(status_code=404, detail="No such result.")
    runs = _runs(run)
    await runs.set_preview(run["_id"], index, media_type, data)
    results = run["results"]
    results[index]["preview"] = True
    await runs.update(run["_id"], {"results": results})


@app.post(f"{PREFIX}/runs/{{run_id}}/databrowser", tags=[TAG_JOBS])
async def job_databrowser(
    body: JobData, run: Dict[str, Any] = Depends(job_run)
) -> Dict[str, str]:
    """Add results to the databrowser as the owner's user data."""
    from ..databrowser_api.core import DatabrowserSearch

    if not run.get("may_add_userdata"):
        raise HTTPException(
            status_code=403,
            detail="The run's owner can't add user data (no userdata scope).",
        )
    search = DatabrowserSearch(run["_ctx"])
    metadata = await search._validate_user_metadata(body.user_metadata)
    facets = {"product": run["tool"]["name"], **body.facets}
    try:
        message = await search.add_user_metadata(
            run["username"], metadata, facets=facets
        )
    except Exception as error:
        logger.exception("Run %s: adding user data failed", run["_id"])
        raise HTTPException(
            status_code=500, detail=f"Adding user data failed: {error}"
        ) from None
    await _runs(run).update(run["_id"], {"databrowser": str(message)})
    return {"status": str(message)}


@app.post(f"{PREFIX}/runs/{{run_id}}/end", tags=[TAG_JOBS], status_code=204)
async def job_end(body: JobEnd, run: Dict[str, Any] = Depends(job_run)) -> None:
    """The tool has ended; the run token stops working."""
    now = datetime.now(timezone.utc)
    await _runs(run).update(
        run["_id"],
        {
            "status": "completed"
            if body.exit_code == 0 and not body.signal
            else "failed",
            "exit_code": body.exit_code,
            "signal": body.signal,
            "refine": bool(body.signal),
            "ended_at": now,
            "token_hash": None,
        },
        when={"status": {"$in": ["submitting", "queued", "running"]}},
    )


__all__ = ["PREFIX"]
