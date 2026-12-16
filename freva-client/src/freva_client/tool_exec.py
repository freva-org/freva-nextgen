"""``freva-client tool exec``: what the job of a tool's run runs.

jobgate starts ``freva-client tool exec <run> --host <freva>`` as the user,
with the run's token in ``FREVA_RUN_TOKEN``. It:

1. fetches the job input and how to start the tool;
2. makes the output directory, writes the input there
   (``freva-run.json``) and reports the start (host, directory);
3. runs the tool's command with the input's path as last argument, in the
   tool's directory (or the output directory), with its environment's
   ``bin`` first on ``PATH``, and sends its output while it runs;
4. reports the results: the files the tool lists in
   ``<output_dir>/freva-results.json``, or else every file it made; with
   previews of images, and the data for the databrowser;
5. reports the end, with the exit code.

The tool never sees the run token. A ``SIGTERM`` (cancel, time limit) is
passed on to the tool, which gets 30 seconds before it is killed.

``freva-results.json`` is a list of results::

    [{"path": "plots/tas.png", "caption": "Mean temperature"},
     {"path": "tas_mean.nc", "databrowser": {"project": "my-analysis"}}]

``path`` relative to the output directory or absolute; ``type`` (image,
data, text, other) is guessed from the suffix if missing; ``databrowser``
(facets, or ``true``) adds a data file to the databrowser as your data.
"""

import json
import os
import queue
import signal
import socket
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import IO, Any, Dict, List, Mapping, Optional, Sequence, Tuple

import requests

ENV_TOKEN = "FREVA_RUN_TOKEN"
INPUT_FILE = "freva-run.json"
RESULTS_FILE = "freva-results.json"
PATH = "/tools/v1/runs"
SEND_EVERY = 1.0
"""Seconds between two sends of output."""
CHUNK_BYTES = 256 * 1024
MAX_RESULTS = 10000
PREVIEW_BYTES = 2 * 1024 * 1024
PREVIEW_SIZE = 800
GRACE = 30.0
"""Seconds the tool has to end after a SIGTERM."""

_TYPES = {
    "image": {".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg"},
    "data": {".nc", ".nc4", ".grb", ".grib", ".grib2", ".zarr", ".h5", ".hdf5"},
    "text": {".txt", ".log", ".csv", ".json", ".md", ".html", ".toml", ".yaml"},
}
_MEDIA = {
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".gif": "image/gif",
    ".webp": "image/webp",
}


class ExecError(RuntimeError):
    """The run can't be started."""


# ---------------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------------


def result_type(path: str) -> str:
    """``image``, ``data``, ``text`` or ``other``, by the file's suffix."""
    suffix = Path(path).suffix.lower()
    for kind, suffixes in _TYPES.items():
        if suffix in suffixes:
            return kind
    return "other"


def tool_environment(
    base: Mapping[str, str], prefix: Optional[str], run_id: str, output_dir: Path
) -> Dict[str, str]:
    """The tool's environment: without the run token; the tool's
    environment's ``bin`` first on ``PATH``."""
    env = {k: v for k, v in base.items() if k != ENV_TOKEN}
    if prefix:
        env["PATH"] = os.pathsep.join(
            p for p in (str(Path(prefix) / "bin"), env.get("PATH", "")) if p
        )
    env["FREVA_RUN_ID"] = run_id
    env["FREVA_OUTPUT_DIR"] = str(output_dir)
    return env


def command_line(
    command: Sequence[str], prefix: Optional[str], input_path: Path
) -> List[str]:
    """The tool's command, its program found in the environment first."""
    program = command[0]
    if prefix and "/" not in program:
        candidate = Path(prefix) / "bin" / program
        if candidate.exists():
            program = str(candidate)
    return [program, *command[1:], str(input_path)]


def listed_results(output_dir: Path, listing: Any) -> List[Dict[str, Any]]:
    """The results ``freva-results.json`` lists, checked."""
    if not isinstance(listing, list):
        raise ValueError(f"{RESULTS_FILE} must hold a list")
    results = []
    for item in listing[:MAX_RESULTS]:
        if isinstance(item, str):
            item = {"path": item}
        if not isinstance(item, dict) or not isinstance(item.get("path"), str):
            raise ValueError(f"{RESULTS_FILE}: every result needs a path")
        path = Path(item["path"])
        path = path if path.is_absolute() else output_dir / path
        facets = item.get("databrowser")
        results.append(
            {
                "path": str(path),
                "type": str(item.get("type") or result_type(str(path))),
                "caption": str(item.get("caption", "")),
                "facets": facets
                if isinstance(facets, dict)
                else ({} if facets else None),
            }
        )
    return results


def found_results(output_dir: Path) -> List[Dict[str, Any]]:
    """Every file the tool made (without freva's own files)."""
    files = sorted(
        p
        for p in output_dir.rglob("*")
        if p.is_file() and p.name not in (INPUT_FILE, RESULTS_FILE)
    )
    return [
        {"path": str(p), "type": result_type(str(p)), "caption": "", "facets": None}
        for p in files[:MAX_RESULTS]
    ]


def preview(path: Path) -> Optional[Tuple[str, bytes]]:
    """A preview of an image: scaled to 800 px with Pillow if it is
    installed, else the image itself if it is small enough."""
    media = _MEDIA.get(path.suffix.lower())
    if media is None or not path.is_file():
        return None
    try:
        from io import BytesIO

        from PIL import Image  # optional

        with Image.open(path) as image:
            image.thumbnail((PREVIEW_SIZE, PREVIEW_SIZE))
            buffer = BytesIO()
            image.save(buffer, format="PNG")
            data = buffer.getvalue()
            if len(data) <= PREVIEW_BYTES:
                return "image/png", data
    except Exception:  # no Pillow, or an image it can't read
        pass
    if path.stat().st_size <= PREVIEW_BYTES:
        return media, path.read_bytes()
    return None


# ---------------------------------------------------------------------------
# Talking to freva-rest
# ---------------------------------------------------------------------------


@dataclass
class Reporter:
    """Calls the run's job endpoints with the run token, retrying."""

    url: str
    token: str
    tries: int = 5
    session: requests.Session = field(default_factory=requests.Session)

    def __post_init__(self) -> None:
        self.session.headers["Authorization"] = f"Bearer {self.token}"

    def call(self, method: str, path: str, **kwargs: Any) -> requests.Response:
        """A request; connection errors and 5xx are tried again."""
        error: Optional[Exception] = None
        for attempt in range(self.tries):
            try:
                response = self.session.request(
                    method, f"{self.url}{path}", timeout=60, **kwargs
                )
                if response.status_code < 500:
                    if not response.ok:
                        raise ExecError(
                            f"{method} {path}: {response.status_code}: {response.text}"
                        )
                    return response
                error = ExecError(f"{method} {path}: {response.status_code}")
            except requests.RequestException as exc:
                error = exc
            time.sleep(min(2**attempt, 30))
        raise ExecError(f"freva can't be reached: {error}")


@dataclass
class OutputSender:
    """Collects the tool's output and sends it in chunks."""

    reporter: Reporter
    seq: int = 0
    lines: "queue.Queue[Optional[Tuple[str, str]]]" = field(default_factory=queue.Queue)

    def reader(self, stream: IO[bytes], name: str) -> threading.Thread:
        """A thread putting ``stream``'s lines on the queue."""

        def read() -> None:
            for raw in iter(stream.readline, b""):
                self.lines.put((name, raw.decode("utf-8", "replace")))
            self.lines.put(None)

        thread = threading.Thread(target=read, daemon=True)
        thread.start()
        return thread

    def note(self, text: str) -> None:
        """A line of freva's own."""
        print(text, file=sys.stderr)
        self.lines.put(("freva", text + "\n"))

    def send(self, pending: List[Tuple[str, str]]) -> None:
        """Send lines, one chunk per stream change or size."""
        chunks: List[Dict[str, Any]] = []
        for name, text in pending:
            last = chunks[-1] if chunks else None
            if last and last["stream"] == name and len(last["text"]) < CHUNK_BYTES:
                last["text"] += text
                continue
            chunks.append(
                {
                    "seq": self.seq,
                    "time": datetime.now(timezone.utc).isoformat(),
                    "stream": name,
                    "text": text,
                }
            )
            self.seq += 1
        if chunks:
            try:
                self.reporter.call("POST", "/output", json={"chunks": chunks})
            except ExecError as error:  # output is lost; the run goes on
                print(f"freva: output not sent: {error}", file=sys.stderr)

    def pump(self, readers: int, done: threading.Event) -> None:
        """Send until every reader has ended."""
        ended = 0
        pending: List[Tuple[str, str]] = []
        last = time.monotonic()
        while ended < readers or not self.lines.empty():
            try:
                item = self.lines.get(timeout=0.2)
                if item is None:
                    ended += 1
                else:
                    pending.append(item)
                    if item[0] in ("stdout", "stderr"):
                        target = sys.stdout if item[0] == "stdout" else sys.stderr
                        target.write(item[1])
            except queue.Empty:
                pass
            size = sum(len(t) for _, t in pending)
            if pending and (
                time.monotonic() - last >= SEND_EVERY or size >= CHUNK_BYTES
            ):
                self.send(pending)
                pending, last = [], time.monotonic()
        self.send(pending)
        done.set()


# ---------------------------------------------------------------------------
# The run
# ---------------------------------------------------------------------------


def _report_results(reporter: Reporter, sender: OutputSender, output_dir: Path) -> None:
    listing = output_dir / RESULTS_FILE
    try:
        if listing.is_file():
            results = listed_results(output_dir, json.loads(listing.read_text()))
        else:
            results = found_results(output_dir)
    except (ValueError, OSError) as error:
        sender.note(f"freva: no results: {error}")
        return
    public = []
    for item in results:
        path = Path(item["path"])
        public.append(
            {
                "path": str(path),
                "type": item["type"],
                "caption": item["caption"],
                "size": path.stat().st_size if path.is_file() else None,
                "databrowser": item["facets"] is not None,
            }
        )
    reporter.call("POST", "/results", json={"results": public})
    for index, item in enumerate(results):
        if item["type"] != "image":
            continue
        found = preview(Path(item["path"]))
        if found is not None:
            media, data = found
            reporter.call(
                "PUT",
                f"/results/{index}/preview",
                data=data,
                headers={"Content-Type": media},
            )
    for item in results:
        if item["facets"] is None:
            continue
        try:
            from .utils.databrowser_utils import UserDataHandler

            metadata = UserDataHandler([item["path"]]).user_metadata
            reporter.call(
                "POST",
                "/databrowser",
                json={"user_metadata": metadata, "facets": item["facets"]},
            )
        except (ExecError, FileNotFoundError, ValueError) as error:
            sender.note(f"freva: {item['path']} not added to the databrowser: {error}")


def exec_run(
    run_id: str, host: str, environ: Optional[Mapping[str, str]] = None
) -> int:
    """Run the tool of ``run_id``; the tool's exit code."""
    from .utils.databrowser_utils import Config

    env = dict(os.environ if environ is None else environ)
    token = env.get(ENV_TOKEN, "")
    if not token:
        raise ExecError(f"{ENV_TOKEN} is not set: this runs in a tool's job only.")
    reporter = Reporter(f"{Config(host).api_url}{PATH}/{run_id}", token)
    job = reporter.call("GET", "/input").json()
    job_input = job["input"]
    output_dir = Path(os.path.expanduser(job_input["output_dir"]))
    output_dir.mkdir(parents=True, exist_ok=True)
    job_input["output_dir"] = str(output_dir)
    input_path = output_dir / INPUT_FILE
    input_path.write_text(json.dumps(job_input, indent=2) + "\n", encoding="utf-8")
    reporter.call(
        "POST",
        "/start",
        json={"host": socket.gethostname(), "output_dir": str(output_dir)},
    )
    prefix = (job.get("environment") or {}).get("prefix")
    argv = command_line(job["command"], prefix, input_path)
    sender = OutputSender(reporter)
    try:
        process = subprocess.Popen(
            argv,
            cwd=job.get("directory") or output_dir,
            env=tool_environment(env, prefix, run_id, output_dir),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
        )
    except OSError as error:
        sender.note(f"freva: the tool can't start: {error}")
        sender.pump(0, threading.Event())  # send the note
        reporter.call("POST", "/end", json={"exit_code": 127, "signal": None})
        return 127

    stopping = threading.Event()

    def stop(signum: int, _frame: Any) -> None:
        stopping.set()
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass

    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, stop)
    assert process.stdout is not None and process.stderr is not None
    sender.reader(process.stdout, "stdout")
    sender.reader(process.stderr, "stderr")
    done = threading.Event()
    pump = threading.Thread(target=sender.pump, args=(2, done), daemon=True)
    pump.start()
    while process.poll() is None:
        if stopping.is_set():
            try:
                process.wait(GRACE)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
        time.sleep(0.2)
    done.wait(60)
    code = process.returncode
    signal_name = signal.Signals(-code).name if code < 0 else None
    exit_code = 128 - code if code < 0 else code
    if stopping.is_set() and signal_name is None:
        signal_name = "SIGTERM"
    if not stopping.is_set():
        _report_results(reporter, sender, output_dir)
        sender.pump(0, threading.Event())
    reporter.call("POST", "/end", json={"exit_code": exit_code, "signal": signal_name})
    return exit_code
