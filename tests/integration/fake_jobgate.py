"""A jobgate for the tests: its API v1, with local processes for jobs.

A submitted job runs ``python -m freva_client <args>`` (the program must be
``freva-client``) with the requested environment, as jobgate's single-user
mode would on a cluster. ``hold`` keeps new jobs queued without running
them; ``vanish`` ends a job as if the scheduler killed it.
"""

import os
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import uvicorn
from fastapi import FastAPI, Header, HTTPException, Request

CALLER_TOKEN = "jgc_test-freva"


@dataclass
class Job:
    """A job and its process."""

    id: str
    user: str
    args: List[str]
    environment: Dict[str, str]
    submitted_at: datetime
    process: Optional["subprocess.Popen[bytes]"] = None
    outcome: Optional[str] = None
    log: str = ""
    """The file with the job's stdout and stderr."""


@dataclass
class FakeJobgate:
    """The state of the fake gateway."""

    url: str = ""
    tokens: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    jobs: Dict[str, Job] = field(default_factory=dict)
    requests: List[Dict[str, Any]] = field(default_factory=list)
    hold: bool = False
    max_days: int = 30

    def user_of(self, authorization: str) -> str:
        token = authorization.removeprefix("Bearer ")
        record = next((r for r in self.tokens.values() if r["token"] == token), None)
        if record is None:
            raise HTTPException(status_code=401, detail="Invalid gateway token.")
        return str(record["user"])

    def info(self, job: Job) -> Dict[str, Any]:
        now = datetime.now(timezone.utc)
        if job.process is None:
            status, reason = (
                ("ENDED", "CANCELLED") if job.outcome else ("QUEUED", "PENDING")
            )
        elif job.process.poll() is None:
            status, reason = "RUNNING", "RUNNING"
        else:
            status = "ENDED"
            if job.outcome is None:
                job.outcome = "completed" if job.process.returncode == 0 else "failed"
            reason = job.outcome.upper()
        return {
            "id": job.id,
            "scheduler": "fake",
            "scheduler_job_id": job.id[:6],
            "user": job.user,
            "caller": "freva",
            "name": "job",
            "submitted_at": job.submitted_at.isoformat(),
            "status": status,
            "reason": reason,
            "outcome": job.outcome if status == "ENDED" else None,
            "updated_at": now.isoformat(),
            "ended_at": now.isoformat() if status == "ENDED" else None,
            "final": status == "ENDED",
        }

    def start(self, job: Job) -> None:
        env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith(("FREVA_TOKEN", "OIDC_"))
        }
        env.update(job.environment)
        handle, job.log = tempfile.mkstemp(prefix=f"job-{job.id}-", suffix=".log")
        with os.fdopen(handle, "wb") as log:
            job.process = subprocess.Popen(
                [sys.executable, "-m", "freva_client", *job.args],
                env=env,
                stdout=log,
                stderr=subprocess.STDOUT,
            )

    def vanish(self, job_id: str, outcome: str = "out_of_memory") -> None:
        """End a job as the scheduler would, without a report."""
        job = self.jobs[job_id]
        job.outcome = outcome
        if job.process is not None and job.process.poll() is None:
            job.process.kill()
            job.process.wait()

    def wait(self, job_id: str, timeout: float = 120) -> str:
        """Wait for a job's process; its output."""
        job = self.jobs[job_id]
        if job.process is not None:
            job.process.wait(timeout=timeout)
        return Path(job.log).read_text() if job.log else ""


def make_app(gate: FakeJobgate) -> FastAPI:
    app = FastAPI()

    def caller(token: str) -> None:
        if token != CALLER_TOKEN:
            raise HTTPException(status_code=401, detail="Invalid caller token.")

    @app.post("/api/v1/tokens", status_code=201)
    async def new_token(
        request: Request,
        authorization: str = Header(""),
        jobgate_caller_token: str = Header(""),
    ) -> Dict[str, Any]:
        caller(jobgate_caller_token)
        body = await request.json()
        idp = authorization.removeprefix("Bearer ")
        if not idp.startswith("idp-"):
            raise HTTPException(status_code=401, detail="Not an IdP token.")
        user = idp.removeprefix("idp-")
        if sum(r["user"] == user for r in gate.tokens.values()) >= 1:
            raise HTTPException(status_code=409, detail="Too many tokens.")
        now = datetime.now(timezone.utc)
        record = {
            "id": secrets.token_hex(4),
            "token": f"jg_{secrets.token_urlsafe(16)}",
            "user": user,
            "issuer": "test",
            "caller": "freva",
            "label": body.get("label", ""),
            "created_at": now.isoformat(),
            "expires_at": (now + timedelta(days=gate.max_days)).isoformat(),
        }
        gate.tokens[record["id"]] = record
        return record

    @app.delete("/api/v1/tokens/{token_id}", status_code=204)
    async def revoke(
        token_id: str,
        authorization: str = Header(""),
        jobgate_caller_token: str = Header(""),
    ) -> None:
        caller(jobgate_caller_token)
        gate.user_of(authorization)
        gate.tokens.pop(token_id, None)

    @app.post("/api/v1/jobs", status_code=201)
    async def submit(
        request: Request,
        authorization: str = Header(""),
        jobgate_caller_token: str = Header(""),
    ) -> Dict[str, Any]:
        caller(jobgate_caller_token)
        user = gate.user_of(authorization)
        body = await request.json()
        gate.requests.append(body)
        if body["program"] != "freva-client" or body["args"][:2] != ["tool", "exec"]:
            raise HTTPException(status_code=403, detail="Not allowed.")
        job = Job(
            id=secrets.token_hex(8),
            user=user,
            args=body["args"],
            environment=body.get("environment", {}),
            submitted_at=datetime.now(timezone.utc),
        )
        gate.jobs[job.id] = job
        if not gate.hold:
            gate.start(job)
        return gate.info(job)

    @app.get("/api/v1/jobs")
    async def jobs(
        authorization: str = Header(""), jobgate_caller_token: str = Header("")
    ) -> List[Dict[str, Any]]:
        caller(jobgate_caller_token)
        user = gate.user_of(authorization)
        return [gate.info(j) for j in gate.jobs.values() if j.user == user]

    @app.get("/api/v1/jobs/{job_id}")
    async def job(
        job_id: str,
        authorization: str = Header(""),
        jobgate_caller_token: str = Header(""),
    ) -> Dict[str, Any]:
        caller(jobgate_caller_token)
        user = gate.user_of(authorization)
        found = gate.jobs.get(job_id)
        if found is None or found.user != user:
            raise HTTPException(status_code=404, detail="No such job.")
        return gate.info(found)

    @app.delete("/api/v1/jobs/{job_id}", status_code=202)
    async def cancel(
        job_id: str,
        authorization: str = Header(""),
        jobgate_caller_token: str = Header(""),
    ) -> Dict[str, Any]:
        caller(jobgate_caller_token)
        user = gate.user_of(authorization)
        found = gate.jobs.get(job_id)
        if found is None or found.user != user:
            raise HTTPException(status_code=404, detail="No such job.")
        found.outcome = "cancelled"
        if found.process is not None and found.process.poll() is None:
            found.process.terminate()  # the scheduler's SIGTERM
            try:
                found.process.wait(timeout=60)
            except subprocess.TimeoutExpired:
                found.process.kill()
        return gate.info(found)

    return app


def serve() -> FakeJobgate:
    """Start a fake jobgate on a free port; it runs until the tests end."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    gate = FakeJobgate(url=f"http://127.0.0.1:{port}")
    config = uvicorn.Config(
        make_app(gate), host="127.0.0.1", port=port, log_level="error"
    )
    server = uvicorn.Server(config)
    threading.Thread(target=server.run, daemon=True).start()
    for _ in range(100):
        with socket.socket() as sock:
            if sock.connect_ex(("127.0.0.1", port)) == 0:
                return gate
        time.sleep(0.05)
    raise RuntimeError("the fake jobgate didn't start")
