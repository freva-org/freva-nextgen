"""Runs: their states, tokens, visibility and history queries. Pure.

A run goes through these states::

    submitting -> queued -> running -> completed | failed
                      \\         \\-> cancelled | timeout | out_of_memory
                       \\-> broken   (the job couldn't be submitted)

``completed`` and ``failed`` come from the job's own report (its exit
code); ``cancelled``, ``timeout`` and ``out_of_memory`` from jobgate, when
the workload manager ended the job (the periodic sweep, or a read of the
run). A job that reported its end because of a signal is ``failed`` until
jobgate says how it was ended.

The job authenticates with a **run token** (``frt_<run>_<secret>``): good
for its own run only, until the job's time limit plus a margin or until
the run ends. Only its hash is stored.

Visibility (freva-legacy's flags): ``private`` (the owner), ``shared``
(the owner and ``shared_with``), ``public`` (every member of the project);
``deleted`` hides a run from the history, until its owner sets another
flag. Admins see every run of their projects.
"""

import hmac
import re
import secrets
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Dict, Final, FrozenSet, List, Literal, Mapping, Optional

from ..projects.access import hash_token

Status = Literal[
    "submitting",
    "queued",
    "running",
    "completed",
    "failed",
    "cancelled",
    "timeout",
    "out_of_memory",
    "broken",
]
STATUSES: Final = (
    "submitting",
    "queued",
    "running",
    "completed",
    "failed",
    "cancelled",
    "timeout",
    "out_of_memory",
    "broken",
)
ACTIVE: Final = frozenset({"submitting", "queued", "running"})
"""States a run can leave; every other one is final."""

Flag = Literal["private", "shared", "public", "deleted"]
FLAGS: Final = ("private", "shared", "public", "deleted")

RUN_TOKEN_PREFIX: Final = "frt_"
_RUN_TOKEN = re.compile(r"^frt_([0-9a-f]{16})_[A-Za-z0-9_-]{32,}$")
TOKEN_MARGIN: Final = timedelta(hours=1)
"""How long a run token outlives the job's time limit."""
QUEUE_ALLOWANCE: Final = timedelta(days=2)
"""How long a job may wait in the queue before its token runs out."""
DEFAULT_TOKEN_LIFETIME: Final = timedelta(days=7)
"""A run token's lifetime when the job has no time limit of its own."""

_TIME = re.compile(
    r"^(?:(?P<d>[0-9]+)-)?(?P<h>[0-9]{1,2}):(?P<m>[0-9]{2}):(?P<s>[0-9]{2})$"
)
_PLACEHOLDERS: Final = frozenset({"user", "project", "tool", "run"})
_PLACEHOLDER = re.compile(r"{([^{}]*)}")


def new_run_id() -> str:
    """A new run id: 16 hex characters."""
    return secrets.token_hex(8)


def new_run_token(run_id: str) -> str:
    """A new run token for ``run_id``."""
    return f"{RUN_TOKEN_PREFIX}{run_id}_{secrets.token_urlsafe(32)}"


def is_run_token(token: str) -> bool:
    """Whether a bearer token looks like a run token."""
    return token.startswith(RUN_TOKEN_PREFIX)


def run_of_token(token: str) -> Optional[str]:
    """The run id of a well-formed run token, else ``None``."""
    match = _RUN_TOKEN.match(token)
    return match.group(1) if match else None


def token_matches(token: str, stored_hash: Optional[str]) -> bool:
    """Whether ``token`` is the one whose hash is stored (constant time)."""
    return bool(stored_hash) and hmac.compare_digest(
        hash_token(token), stored_hash or ""
    )


def time_limit(value: Optional[str]) -> Optional[timedelta]:
    """A wall-clock limit (``HH:MM:SS``, ``D-HH:MM:SS``) as a duration."""
    match = _TIME.match(value or "")
    if not match:
        return None
    return timedelta(
        days=int(match["d"] or 0),
        hours=int(match["h"]),
        minutes=int(match["m"]),
        seconds=int(match["s"]),
    )


def token_expiry(now: datetime, time: Optional[str]) -> datetime:
    """When the run token of a job with this time limit expires: after the
    limit, the time the job may wait in the queue, and a margin."""
    limit = time_limit(time)
    if limit is None:
        return now + DEFAULT_TOKEN_LIFETIME
    return now + QUEUE_ALLOWANCE + limit + TOKEN_MARGIN


def check_output_dir(template: str) -> str:
    """``template`` if it only uses the known placeholders."""
    unknown = sorted(set(_PLACEHOLDER.findall(template)) - _PLACEHOLDERS)
    if unknown:
        raise ValueError(
            f"unknown placeholders in the output directory: {', '.join(unknown)} "
            f"(known: {', '.join(sorted(_PLACEHOLDERS))})"
        )
    if not (template.startswith("/") or template.startswith("~")):
        raise ValueError("the output directory must be absolute or start with ~")
    return template


def output_dir(template: str, *, user: str, project: str, tool: str, run: str) -> str:
    """The run's output directory; ``~`` stays for the job to expand."""
    return check_output_dir(template).format(
        user=user, project=project, tool=tool, run=run
    )


# ---------------------------------------------------------------------------
# What jobgate says
# ---------------------------------------------------------------------------

_OUTCOMES: Final[Dict[str, Status]] = {
    "completed": "completed",
    "failed": "failed",
    "cancelled": "cancelled",
    "timeout": "timeout",
    "out_of_memory": "out_of_memory",
}


def status_from_job(
    current: str, job: Mapping[str, Any], refine: bool = False
) -> Optional[Status]:
    """The run's new state after jobgate's answer ``job``; ``None``: no change.

    The job's own report wins: a run that ended by its report keeps its
    state, unless it ended by a signal (``refine``) and jobgate knows why
    (cancelled, timeout, out of memory). A job that ended without a report
    takes jobgate's outcome; ``completed`` without a report is ``failed``
    (the tool never said so).
    """
    status = job.get("status")
    outcome = job.get("outcome")
    if current not in ACTIVE:
        if refine and outcome in ("cancelled", "timeout", "out_of_memory"):
            return _OUTCOMES[outcome]
        return None
    if status == "RUNNING" and current in ("submitting", "queued"):
        return "running"
    if status == "QUEUED" and current == "submitting":
        return "queued"
    if status == "ENDED" and job.get("final"):
        if outcome in (None, "completed"):
            return "failed"
        return _OUTCOMES.get(str(outcome), "failed")
    return None


# ---------------------------------------------------------------------------
# Who sees what
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Viewer:
    """Who asks for runs."""

    name: str
    admin: bool = False


def may_read(run: Mapping[str, Any], viewer: Viewer) -> bool:
    """Whether ``viewer`` may see ``run`` (a run document)."""
    if viewer.admin or run.get("owner") == viewer.name:
        return True
    flag = run.get("flag", "private")
    if flag == "public":
        return True
    return flag == "shared" and viewer.name in run.get("shared_with", [])


def may_change(run: Mapping[str, Any], viewer: Viewer) -> bool:
    """Whether ``viewer`` may change, cancel or re-run ``run``."""
    return viewer.admin or run.get("owner") == viewer.name


@dataclass(frozen=True)
class HistoryFilter:
    """What the history lists."""

    tool: Optional[str] = None
    status: FrozenSet[str] = frozenset()
    flag: FrozenSet[str] = frozenset()
    text: Optional[str] = None
    """In the caption or the notes."""
    since: Optional[datetime] = None
    until: Optional[datetime] = None
    owner: Optional[str] = None
    """Admins and shared runs: someone else's."""
    everyone: bool = False
    """Not only one's own runs: also those shared with one, and public ones."""


def history_query(viewer: Viewer, wanted: HistoryFilter) -> Dict[str, Any]:
    """The Mongo query for ``wanted`` as ``viewer`` may see it."""
    parts: List[Dict[str, Any]] = []
    if wanted.owner:
        parts.append({"owner": wanted.owner})
    elif not wanted.everyone:
        parts.append({"owner": viewer.name})
    if not viewer.admin:
        parts.append(
            {
                "$or": [
                    {"owner": viewer.name},
                    {"flag": "public"},
                    {"flag": "shared", "shared_with": viewer.name},
                ]
            }
        )
    if wanted.tool:
        parts.append({"tool.name": wanted.tool})
    if wanted.status:
        parts.append({"status": {"$in": sorted(wanted.status)}})
    if wanted.flag:
        parts.append({"flag": {"$in": sorted(wanted.flag)}})
    else:
        parts.append({"flag": {"$ne": "deleted"}})
    if wanted.text:
        pattern = re.escape(wanted.text)
        parts.append(
            {
                "$or": [
                    {"caption": {"$regex": pattern, "$options": "i"}},
                    {"notes": {"$regex": pattern, "$options": "i"}},
                ]
            }
        )
    created: Dict[str, datetime] = {}
    if wanted.since:
        created["$gte"] = wanted.since
    if wanted.until:
        created["$lt"] = wanted.until
    if created:
        parts.append({"created_at": created})
    return {"$and": parts} if parts else {}


def check_flag_change(
    flag: Optional[str], shared_with: Optional[List[str]]
) -> Optional[str]:
    """Why a change of flag or sharing isn't allowed, or ``None``."""
    if flag is not None and flag not in FLAGS:
        return f"flag must be one of {', '.join(FLAGS)}"
    if shared_with is not None and not all(
        re.fullmatch(r"[A-Za-z0-9._@-]{1,128}", name) for name in shared_with
    ):
        return "shared_with holds user names"
    return None
