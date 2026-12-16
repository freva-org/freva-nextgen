"""Running a tool: its command, its environment, and its results.

Shared by the job of a run on a Freva server (``freva-client tool exec``)
and by trying a tool locally (``freva-tool try``), so both start a tool
and read its results the same way.

A tool lists its results in ``<output_dir>/freva-results.json``::

    [{"path": "plots/tas.png", "caption": "Mean temperature"},
     {"path": "tas_mean.nc", "databrowser": {"project": "my-analysis"}}]

``path`` relative to the output directory or absolute; ``type`` (image,
data, text, other) is guessed from the suffix if missing; ``databrowser``
(facets, or ``true``) adds a data file to the databrowser. Without the
file, every file in the output directory is a result.
"""

import json
import os
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence

INPUT_FILE = "freva-run.json"
"""The job input, in the output directory."""
RESULTS_FILE = "freva-results.json"
"""The tool's list of results, in the output directory."""
MAX_RESULTS = 10000
SECRET_VARIABLES = frozenset({"FREVA_RUN_TOKEN", "FREVA_TOKEN"})
"""Never passed on to a tool."""

_TYPES = {
    "image": {".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg"},
    "data": {".nc", ".nc4", ".grb", ".grib", ".grib2", ".zarr", ".h5", ".hdf5"},
    "text": {".txt", ".log", ".csv", ".json", ".md", ".html", ".toml", ".yaml"},
}


def result_type(path: str) -> str:
    """``image``, ``data``, ``text`` or ``other``, by the file's suffix."""
    suffix = Path(path).suffix.lower()
    for kind, suffixes in _TYPES.items():
        if suffix in suffixes:
            return kind
    return "other"


def tool_environment(
    base: Mapping[str, str],
    prefix: Optional[str],
    run_id: str,
    output_dir: Path,
    variables: Optional[Mapping[str, str]] = None,
) -> Dict[str, str]:
    """The tool's environment: ``base`` without secrets, the environment's
    ``variables``, its ``bin`` first on ``PATH``, and ``FREVA_RUN_ID``,
    ``FREVA_OUTPUT_DIR``."""
    env = {k: v for k, v in base.items() if k not in SECRET_VARIABLES}
    env.update({k: v for k, v in (variables or {}).items() if k != "PATH"})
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
    """The tool's command with the job input's path; its program found in
    the environment's ``bin`` first."""
    program = command[0]
    if prefix and "/" not in program:
        candidate = Path(prefix) / "bin" / program
        if candidate.exists():
            program = str(candidate)
    return [program, *command[1:], str(input_path)]


def listed_results(output_dir: Path, listing: Any) -> List[Dict[str, Any]]:
    """The results ``freva-results.json`` lists, checked.

    :raises ValueError: if the listing isn't a list of results with paths.
    """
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


def results(output_dir: Path) -> List[Dict[str, Any]]:
    """The run's results: as listed, or every file.

    :raises ValueError: if ``freva-results.json`` is invalid.
    """
    listing = output_dir / RESULTS_FILE
    if listing.is_file():
        try:
            data = json.loads(listing.read_text(encoding="utf-8"))
        except json.JSONDecodeError as error:
            raise ValueError(f"{RESULTS_FILE} isn't JSON: {error}") from None
        return listed_results(output_dir, data)
    return found_results(output_dir)
