"""What the tool endpoints do, between the web layer and the stores.

- :func:`gateway_token`: the user's jobgate token; a login renews it.
- :func:`resolve_searches`: a run's searches, run once at submit.
- :func:`submit_run`, :func:`refresh_run`, :func:`cancel_run`.
- :func:`sweep`: runs whose jobs ended without saying so.
"""

import asyncio
import contextlib
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional, Tuple

from freva_tool.inputs import job_input, resolve_parameters, search_facets
from freva_tool.manifest import Manifest, Resources

from ..config import ServerConfig
from ..logger import logger
from ..projects.access import USERDATA, hash_token
from . import secret
from .jobgate import Jobgate, JobgateError
from .runs import (
    ACTIVE,
    new_run_id,
    new_run_token,
    output_dir,
    status_from_job,
    token_expiry,
)
from .store import GATEWAY_TOKENS, GatewayTokenStore, RunStore

PROGRAM = "freva-client"
"""What jobgate runs: ``freva-client tool exec <run> --host <url>``."""
TOKEN_RENEW_BEFORE = timedelta(hours=1)
"""A gateway token with less time left than this is renewed at a login."""
REFRESH_AFTER = timedelta(seconds=30)
"""How stale a run's state may be before a read asks jobgate."""


_SEARCH_ARGUMENTS = frozenset(
    {"uniq_key", "flavour", "start", "multi_version", "translate", "user_name"}
)
"""Keyword arguments of the databrowser's search, not facets."""


class ToolsError(RuntimeError):
    """A tool request that can't be done; ``status`` is the HTTP status."""

    def __init__(self, status: int, detail: str) -> None:
        self.status = status
        self.detail = detail
        super().__init__(detail)


def jobgate(config: ServerConfig) -> Jobgate:
    """The deployment's jobgate."""
    if not config.jobgate_url or not config.jobgate_caller_token:
        raise ToolsError(503, "This server runs no tools: it has no jobgate.")
    return Jobgate(config.jobgate_url, config.jobgate_caller_token)


def _token_store(config: ServerConfig) -> GatewayTokenStore:
    return GatewayTokenStore(config.mongo_client[config.mongo_db][GATEWAY_TOKENS])


def _key(config: ServerConfig) -> bytes:
    try:
        return secret.load_key(config.jobgate_token_key)
    except secret.BadKey as error:
        logger.error("Gateway tokens: %s", error)
        raise ToolsError(503, "This server can't keep jobgate tokens.") from None


def _parse_time(value: Any) -> datetime:
    when = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    return when if when.tzinfo else when.replace(tzinfo=timezone.utc)


async def stored_gateway_token(
    config: ServerConfig, user: str, at_least: datetime
) -> Optional[Tuple[str, datetime]]:
    """The user's stored gateway token, if it lives until ``at_least``."""
    gate = jobgate(config)
    record = await _token_store(config).get(user, gate.url)
    if record is None or record["expires_at"] < at_least:
        return None
    try:
        token = secret.unseal(_key(config), record["sealed"], f"{user} {gate.url}")
    except secret.Unsealable:
        logger.warning("Gateway token of %s doesn't open (key changed?)", user)
        return None
    return token, record["expires_at"]


async def gateway_token(
    config: ServerConfig,
    user: str,
    credential: str = "",
    host: str = "",
    at_least: Optional[datetime] = None,
    label: str = "freva-rest",
) -> Tuple[str, datetime]:
    """The user's jobgate token and its expiry.

    The stored one while it lives long enough (``at_least``; default an
    hour from now). Otherwise a new one, for which the user must be logged
    in (``credential``: the login's token): freva-rest gets the user's
    token of the identity provider from the login's session and hands it
    to jobgate, which exchanges it. The old token is revoked first (jobgate
    allows few per user). A new token lives as long as jobgate allows.

    :raises ToolsError: 409 without a login, 502 if jobgate refuses.
    """
    now = datetime.now(timezone.utc)
    need = at_least or now + TOKEN_RENEW_BEFORE
    found = await stored_gateway_token(config, user, need)
    if found is not None:
        return found
    if not credential:
        raise ToolsError(
            409,
            "No jobgate token for you yet, or it runs out: log in once "
            "(freva-client auth) and run a tool, or make a new API token with "
            "the tools scope while logged in.",
        )
    from ..auth import auth

    try:
        idp = await auth.idp_token(credential, host=host or None)
    except Exception as error:  # the provider refused, or no session
        logger.warning("No provider token for %s: %s", user, error)
        raise ToolsError(
            409, "Your login can't be renewed: log in again (freva-client auth)."
        ) from None
    gate = jobgate(config)
    store = _token_store(config)
    old = await store.get(user, gate.url)
    if old is not None:
        with contextlib.suppress(secret.Unsealable, JobgateError):
            token = secret.unseal(_key(config), old["sealed"], f"{user} {gate.url}")
            await gate.revoke_token(token, old["token_id"])
    try:
        new = await gate.new_token(idp.access_token, None, label)
    except JobgateError as error:
        raise ToolsError(502, f"jobgate refused a token: {error.detail}") from None
    expires = _parse_time(new["expires_at"])
    sealed = secret.seal(_key(config), new["token"], f"{user} {gate.url}")
    await store.put(user, gate.url, new["id"], sealed, expires)
    return new["token"], expires


# ---------------------------------------------------------------------------
# Searches
# ---------------------------------------------------------------------------


async def resolve_searches(
    ctx: Any,
    user: str,
    searches: Mapping[str, Mapping[str, List[str]]],
    max_files: int,
) -> Dict[str, Dict[str, Any]]:
    """Run each search; ``{result: {"facets": ..., "files": [...]}}``.

    :raises ToolsError: 422 for invalid facets, no files, or too many.
    """
    from fastapi import HTTPException

    from ..databrowser_api.core import DatabrowserSearch

    found: Dict[str, Dict[str, Any]] = {}
    for result, facets in searches.items():
        clash = sorted(set(facets) & _SEARCH_ARGUMENTS)
        if clash:
            raise ToolsError(
                422, f"{result}: {', '.join(clash)} can't be search facets."
            )
        query: Dict[str, Any] = {k: list(v) for k, v in facets.items()}
        try:
            search = await DatabrowserSearch.validate_parameters(
                ctx, uniq_key="file", user_name=user, **query
            )
        except HTTPException:
            raise ToolsError(
                422, f"{result}: the search {dict(facets)} has invalid facets."
            ) from None
        _, total = await search.init_stream()
        if total == 0:
            raise ToolsError(422, f"{result}: no files match {dict(facets)}.")
        if total > max_files:
            raise ToolsError(
                422,
                f"{result}: {total} files match {dict(facets)}, at most "
                f"{max_files} may: narrow the search.",
            )
        files = [doc["file"] async for doc in search.iter_results("file")]
        found[result] = {"facets": dict(facets), "files": files}
    return found


# ---------------------------------------------------------------------------
# Runs
# ---------------------------------------------------------------------------


def resources(manifest: Manifest, requested: Mapping[str, Any]) -> Dict[str, Any]:
    """The job's resources: the manifest's, changed by the request.

    :raises ToolsError: 422 for values that aren't resources.
    """
    unknown = sorted(set(requested) - {"cpus", "mem", "time"})
    if unknown:
        raise ToolsError(422, f"unknown resources: {', '.join(unknown)}")
    merged = {
        **manifest.run.resources.model_dump(),
        **{k: v for k, v in requested.items() if v is not None},
    }
    try:
        return Resources(**merged).model_dump()
    except ValueError as error:
        raise ToolsError(422, f"resources: {error}") from None


async def submit_run(
    access: Any,
    tool: Mapping[str, Any],
    given: Mapping[str, Any],
    requested: Mapping[str, Any],
    caption: str = "",
    rerun_of: Optional[str] = None,
) -> Dict[str, Any]:
    """Check, resolve, store and submit a run; the stored run.

    A run that can't be submitted is stored as ``broken`` with the reason,
    then the error is raised.
    """
    from freva_tool.inputs import InputError

    ctx = access.ctx
    config: ServerConfig = ctx.config
    gate = jobgate(config)
    manifest = Manifest.model_validate(tool["manifest"])
    try:
        values = resolve_parameters(manifest, given)
    except InputError as error:
        raise ToolsError(422, str(error)) from None
    job_resources = resources(manifest, requested)
    searches = await resolve_searches(
        ctx, access.username, search_facets(manifest, values), config.tools_max_files
    )
    now = datetime.now(timezone.utc)
    run_id = new_run_id()
    token = new_run_token(run_id)
    owner = access.principal.name
    run: Dict[str, Any] = {
        "_id": run_id,
        "tool": {"name": manifest.name, "version": manifest.version},
        "project": ctx.project.id,
        "owner": owner,
        "username": access.preferred_username,
        "parameters": values,
        "searches": searches,
        "resources": job_resources,
        "output_dir": output_dir(
            config.tools_output_dir,
            user=owner,
            project=ctx.project.id,
            tool=manifest.name,
            run=run_id,
        ),
        "status": "submitting",
        "flag": "private",
        "shared_with": [],
        "caption": caption,
        "notes": "",
        "follow": False,
        "results": [],
        "output_bytes": 0,
        "output_truncated": False,
        "may_add_userdata": USERDATA in access.principal.scopes,
        "rerun_of": rerun_of,
        "token_hash": hash_token(token),
        "token_expires": token_expiry(now, job_resources.get("time")),
        "created_at": now,
        "updated_at": now,
    }
    runs = RunStore(ctx.mongo_db)
    await runs.add(run)
    try:
        bearer, _ = await gateway_token(
            config,
            owner,
            access.credential,
            access.host,
            label=f"freva-rest {ctx.project.id}",
        )
        job = await gate.submit(
            bearer,
            PROGRAM,
            ["tool", "exec", run_id, "--host", ctx.proxy],
            {"FREVA_RUN_TOKEN": token},
            f"freva-{manifest.name[:40]}-{run_id[:8]}",
            job_resources,
        )
    except (ToolsError, JobgateError) as error:
        detail = error.detail
        status = error.status if isinstance(error, ToolsError) else 502
        await runs.update(
            run_id,
            {"status": "broken", "error": detail, "ended_at": now, "token_hash": None},
        )
        raise ToolsError(status, detail) from None
    changed = await runs.update(
        run_id,
        {
            "status": status_from_job("submitting", job) or "queued",
            "job": {
                "id": job["id"],
                "scheduler_job_id": job.get("scheduler_job_id", ""),
            },
        },
    )
    return changed or run


def job_document(run: Mapping[str, Any], tool: Mapping[str, Any]) -> Dict[str, Any]:
    """What ``freva-client tool exec`` gets: the job input and how to start
    the tool."""
    manifest = Manifest.model_validate(tool["manifest"])
    files = {result: search["files"] for result, search in run["searches"].items()}
    return {
        "input": job_input(
            manifest, run["_id"], run["output_dir"], run["parameters"], files
        ),
        "command": list(manifest.run.command),
        "directory": manifest.run.directory,
        "environment": manifest.run.environment.model_dump(),
    }


async def refresh_run(
    config: ServerConfig, runs: RunStore, run: Dict[str, Any], force: bool = False
) -> Dict[str, Any]:
    """The run, with its state from jobgate if it may have changed."""
    if "job" not in run or not (run["status"] in ACTIVE or run.get("refine")):
        return run
    now = datetime.now(timezone.utc)
    if not force and run["updated_at"] > now - REFRESH_AFTER:
        return run
    try:
        found = await stored_gateway_token(config, run["owner"], now)
        if found is None:
            return run
        job = await jobgate(config).job(found[0], run["job"]["id"])
    except (ToolsError, JobgateError) as error:
        logger.warning("Run %s: no state from jobgate: %s", run["_id"], error)
        return run
    status = status_from_job(run["status"], job, bool(run.get("refine")))
    changes: Dict[str, Any] = {}
    if status is not None and status != run["status"]:
        changes["status"] = status
    if job.get("final") and (status is not None or run.get("refine")):
        changes["refine"] = False
        changes["token_hash"] = None
        changes.setdefault("ended_at", run.get("ended_at") or now)
        if run["status"] in ACTIVE:
            changes["error"] = (
                f"The job ended without reporting ({job.get('outcome') or 'unknown'})."
            )
    if job.get("status") == "RUNNING" and not run.get("started_at"):
        changes["started_at"] = now
    updated = await runs.update(run["_id"], changes)
    return updated or run


async def cancel_run(
    config: ServerConfig, runs: RunStore, run: Dict[str, Any], access: Any
) -> Dict[str, Any]:
    """Cancel the run's job; the run after."""
    if run["status"] not in ACTIVE or "job" not in run:
        return run
    bearer, _ = await gateway_token(
        config,
        run["owner"],
        access.credential if run["owner"] == access.principal.name else "",
        access.host,
        at_least=datetime.now(timezone.utc),
    )
    try:
        await jobgate(config).cancel(bearer, run["job"]["id"])
    except JobgateError as error:
        raise ToolsError(502, f"jobgate: {error.detail}") from None
    return await refresh_run(config, runs, run, force=True)


async def sweep(contexts: List[Any], age: timedelta = timedelta(minutes=2)) -> int:
    """Refresh the active runs of every project not looked at for ``age``;
    how many changed."""
    changed = 0
    for ctx in contexts:
        config: ServerConfig = ctx.config
        if not config.jobgate_url:
            return 0
        runs = RunStore(ctx.mongo_db)
        older = datetime.now(timezone.utc) - age
        for run in await runs.active(older):
            after = await refresh_run(config, runs, run, force=True)
            changed += after.get("status") != run["status"]
    return changed


async def sweep_periodically(stop: asyncio.Event, every: float = 60.0) -> None:
    """:func:`sweep` until ``stop`` is set."""
    from ..context import projects

    while not stop.is_set():
        try:
            await sweep(projects())
        except Exception as error:  # keep sweeping
            logger.warning("Sweeping the runs failed: %s", error)
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=every)
