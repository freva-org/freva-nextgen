"""Command line interface for freva's analysis tools."""

import json
import sys
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Optional

import typer

from freva_client import tools
from freva_client.utils import exception_handler, logger

from .cli_utils import parse_cli_args, version_callback

tool_app = typer.Typer(
    name="tool",
    help="Run freva's analysis tools as HPC jobs, and manage your runs.",
    pretty_exceptions_short=False,
)

HOST_HELP = (
    "Set the hostname of the freva server, if not set (default) "
    "the hostname is read from a config file"
)


class Flag(str, Enum):
    """Who sees a run."""

    private = "private"
    shared = "shared"
    public = "public"
    deleted = "deleted"


def _host() -> Any:
    return typer.Option(None, "--host", help=HOST_HELP)


def _verbose() -> Any:
    return typer.Option(0, "-v", count=True, help="Increase verbosity")


def _version() -> Any:
    return typer.Option(
        False,
        "-V",
        "--version",
        help="Show version an exit",
        callback=version_callback,
    )


def _values(arguments: Optional[List[str]]) -> Dict[str, Any]:
    """``key=value`` arguments; a key given twice makes a list."""
    parsed = parse_cli_args(arguments or [])
    return {k: (v[0] if len(v) == 1 else v) for k, v in parsed.items()}


def _print_json(data: Any) -> None:
    print(json.dumps(data, indent=3, default=str))


def _follow(run_id: str, host: Optional[str]) -> int:
    """Print the run's output until it ends; its exit code."""
    for chunk in tools.output(run_id, follow=True, host=host):
        if chunk.get("end"):
            status = chunk["status"]
            code = chunk.get("exit_code")
            print(f"Run {run_id}: {status}", file=sys.stderr)
            return (
                int(code) if code is not None else (0 if status == "completed" else 1)
            )
        target = sys.stderr if chunk["stream"] != "stdout" else sys.stdout
        target.write(chunk["text"])
        target.flush()
    return 1


@tool_app.command(name="list", help="The tools you may run.")
@exception_handler
def list_cli(
    host: Optional[str] = _host(),
    as_json: bool = typer.Option(False, "--json", help="Print JSON."),
    verbose: int = _verbose(),
    version: Optional[bool] = _version(),
) -> None:
    """The tools you may run."""
    logger.set_verbosity(verbose)
    found = tools.list_tools(host=host)
    if as_json:
        _print_json(found)
        return
    width = max((len(t["name"]) for t in found), default=0)
    for tool in found:
        print(f"{tool['name']:<{width}}  {tool['version']:<10}  {tool['summary']}")


@tool_app.command(name="show", help="A tool's description and parameters.")
@exception_handler
def show_cli(
    name: str = typer.Argument(..., help="The tool."),
    tool_version: Optional[str] = typer.Option(
        None, "--tool-version", help="Which version; default: the newest."
    ),
    host: Optional[str] = _host(),
    as_json: bool = typer.Option(False, "--json", help="Print JSON."),
    verbose: int = _verbose(),
    version: Optional[bool] = _version(),
) -> None:
    """A tool's description and parameters."""
    logger.set_verbosity(verbose)
    info = tools.tool_info(name, tool_version, host=host)
    if as_json:
        _print_json(info)
        return
    manifest = info["manifest"]
    title = manifest.get("title") or manifest["summary"]
    print(f"{info['name']} {info['version']}: {title}")
    if manifest.get("description"):
        print()
        print(manifest["description"].strip())
    print()
    print("Parameters:")
    for pname, parameter in manifest.get("parameters", {}).items():
        kind = parameter["type"] + (", several" if parameter.get("multiple") else "")
        if parameter.get("mandatory"):
            kind += ", mandatory"
        default = parameter.get("default")
        print(
            f"  {pname} ({kind})"
            + (f", default: {default}" if default is not None else "")
        )
        if parameter.get("help"):
            print(f"      {parameter['help']}")
    print()
    print("Versions: " + ", ".join(info["versions"]))


@tool_app.command(
    name="config",
    help="A config file with the tool's defaults (or a run's parameters).",
)
@exception_handler
def config_cli(
    name: str = typer.Argument(..., help="The tool (or, with --run, a run id)."),
    run: bool = typer.Option(False, "--run", help="NAME is a run: its parameters."),
    tool_version: Optional[str] = typer.Option(
        None, "--tool-version", help="Which version; default: the newest."
    ),
    output: Optional[Path] = typer.Option(
        None, "-o", "--output", help="Write it to this file."
    ),
    host: Optional[str] = _host(),
    verbose: int = _verbose(),
    version: Optional[bool] = _version(),
) -> None:
    """A config file to edit and run with ``tool run --config``."""
    logger.set_verbosity(verbose)
    text = (
        tools.run_config(name, host=host)
        if run
        else tools.config(name, tool_version, host=host)
    )
    if output is None:
        print(text, end="")
    else:
        output.write_text(text, encoding="utf-8")


@tool_app.command(
    name="run",
    help=(
        "Run a tool as a job. Parameters as key=value; a key given twice "
        "makes a list. Prints the run's id; with --follow its output."
    ),
)
@exception_handler
def run_cli(
    name: str = typer.Argument(..., help="The tool."),
    parameters: Optional[List[str]] = typer.Argument(
        None, help="Parameters: key=value."
    ),
    config_file: Optional[Path] = typer.Option(
        None, "--config", help="A config file (see `tool config`)."
    ),
    tool_version: Optional[str] = typer.Option(
        None, "--tool-version", help="Which version; default: the newest."
    ),
    cpus: Optional[int] = typer.Option(None, "--cpus", help="CPUs for the job."),
    mem: Optional[str] = typer.Option(None, "--mem", help="Memory, e.g. 8G."),
    time: Optional[str] = typer.Option(None, "--time", help="Time limit, HH:MM:SS."),
    caption: str = typer.Option("", "--caption", help="A caption for the history."),
    follow: bool = typer.Option(
        False, "-f", "--follow", help="Print the output until the run ends."
    ),
    host: Optional[str] = _host(),
    as_json: bool = typer.Option(False, "--json", help="Print the run as JSON."),
    verbose: int = _verbose(),
    version: Optional[bool] = _version(),
) -> None:
    """Run a tool."""
    logger.set_verbosity(verbose)
    run = tools.run_tool(
        name,
        _values(parameters),
        config_file=config_file.read_text(encoding="utf-8") if config_file else None,
        version=tool_version,
        resources={"cpus": cpus, "mem": mem, "time": time},
        caption=caption,
        host=host,
    )
    if as_json:
        _print_json(run)
    else:
        print(run["id"])
    if follow:
        raise typer.Exit(_follow(run["id"], host))


@tool_app.command(name="history", help="Your runs, newest first.")
@exception_handler
def history_cli(
    tool: Optional[str] = typer.Option(None, "--tool", help="Only this tool."),
    status: Optional[List[str]] = typer.Option(
        None, "--status", help="Only these states."
    ),
    flag: Optional[List[Flag]] = typer.Option(None, "--flag", help="Only these flags."),
    text: Optional[str] = typer.Option(None, "--text", help="In caption or notes."),
    since: Optional[str] = typer.Option(None, "--since", help="Created since (ISO)."),
    until: Optional[str] = typer.Option(None, "--until", help="Created before (ISO)."),
    owner: Optional[str] = typer.Option(None, "--owner", help="Someone else's runs."),
    everyone: bool = typer.Option(
        False, "--everyone", help="Runs shared with you and public ones too."
    ),
    limit: int = typer.Option(20, "-n", "--limit", help="At most this many."),
    host: Optional[str] = _host(),
    as_json: bool = typer.Option(False, "--json", help="Print JSON."),
    verbose: int = _verbose(),
    version: Optional[bool] = _version(),
) -> None:
    """Your runs."""
    logger.set_verbosity(verbose)
    found = tools.history(
        tool=tool,
        status=status or (),
        flag=[f.value for f in flag or ()],
        text=text,
        since=since,
        until=until,
        owner=owner,
        everyone=everyone,
        limit=limit,
        host=host,
    )
    if as_json:
        _print_json(found)
        return
    for run in found["runs"]:
        created = str(run["created_at"])[:16].replace("T", " ")
        tool_name = f"{run['tool']['name']} {run['tool']['version']}"
        print(
            f"{run['id']}  {created}  {run['status']:<13} {tool_name}  {run['caption']}"
        )
    if found["total"] > len(found["runs"]):
        print(f"({len(found['runs'])} of {found['total']})", file=sys.stderr)


@tool_app.command(name="status", help="A run: its state, parameters and results.")
@exception_handler
def status_cli(
    run_id: str = typer.Argument(..., help="The run."),
    host: Optional[str] = _host(),
    verbose: int = _verbose(),
    version: Optional[bool] = _version(),
) -> None:
    """A run."""
    logger.set_verbosity(verbose)
    _print_json(tools.run_info(run_id, host=host))


@tool_app.command(name="output", help="A run's output; --follow until it ends.")
@exception_handler
def output_cli(
    run_id: str = typer.Argument(..., help="The run."),
    follow: bool = typer.Option(False, "-f", "--follow", help="Until the run ends."),
    host: Optional[str] = _host(),
    verbose: int = _verbose(),
    version: Optional[bool] = _version(),
) -> None:
    """A run's output."""
    logger.set_verbosity(verbose)
    if follow:
        raise typer.Exit(_follow(run_id, host))
    for chunk in tools.output(run_id, host=host):
        target = sys.stderr if chunk["stream"] != "stdout" else sys.stdout
        target.write(chunk["text"])


@tool_app.command(name="cancel", help="Cancel a run.")
@exception_handler
def cancel_cli(
    run_id: str = typer.Argument(..., help="The run."),
    host: Optional[str] = _host(),
    verbose: int = _verbose(),
    version: Optional[bool] = _version(),
) -> None:
    """Cancel a run."""
    logger.set_verbosity(verbose)
    print(tools.cancel(run_id, host=host)["status"])


@tool_app.command(
    name="rerun",
    help="Run a tool again as a run did; key=value changes parameters.",
)
@exception_handler
def rerun_cli(
    run_id: str = typer.Argument(..., help="The run."),
    parameters: Optional[List[str]] = typer.Argument(None, help="Changes: key=value."),
    caption: Optional[str] = typer.Option(None, "--caption", help="A new caption."),
    follow: bool = typer.Option(False, "-f", "--follow", help="Print the output."),
    host: Optional[str] = _host(),
    verbose: int = _verbose(),
    version: Optional[bool] = _version(),
) -> None:
    """Run again."""
    logger.set_verbosity(verbose)
    run = tools.rerun(run_id, _values(parameters), caption=caption, host=host)
    print(run["id"])
    if follow:
        raise typer.Exit(_follow(run["id"], host))


@tool_app.command(
    name="edit",
    help="Change a run's caption, notes, flag or who it is shared with.",
)
@exception_handler
def edit_cli(
    run_id: str = typer.Argument(..., help="The run."),
    caption: Optional[str] = typer.Option(None, "--caption"),
    notes: Optional[str] = typer.Option(None, "--notes"),
    flag: Optional[Flag] = typer.Option(None, "--flag", help="Who sees it."),
    share: Optional[List[str]] = typer.Option(
        None, "--share", help="Share with this user (with --flag shared)."
    ),
    host: Optional[str] = _host(),
    verbose: int = _verbose(),
    version: Optional[bool] = _version(),
) -> None:
    """Change a run."""
    logger.set_verbosity(verbose)
    tools.change(
        run_id,
        caption=caption,
        notes=notes,
        flag=flag.value if flag else None,
        shared_with=share,
        host=host,
    )


@tool_app.command(
    name="register",
    help="Admins: register a tool from its freva-tool.toml or pyproject.toml.",
)
@exception_handler
def register_cli(
    manifest: Path = typer.Argument(..., help="freva-tool.toml or pyproject.toml."),
    replace: bool = typer.Option(
        False, "--replace", help="Overwrite this version if it is registered."
    ),
    host: Optional[str] = _host(),
    verbose: int = _verbose(),
    version: Optional[bool] = _version(),
) -> None:
    """Register a tool."""
    logger.set_verbosity(verbose)
    info = tools.register(
        manifest.read_text(encoding="utf-8"), manifest.name, replace, host=host
    )
    print(f"{info['name']} {info['version']}")


@tool_app.command(
    name="install",
    help=(
        "Admins: install a tool on the HPC system and register it: from "
        "freva-forge (owner/name@tag), a git URL, or a directory. Needs git "
        "and pixi, on a machine that sees the HPC file system."
    ),
)
@exception_handler
def install_cli(
    source: str = typer.Argument(..., help="owner/name@tag, a git URL@ref, or a path."),
    into: Path = typer.Option(
        ..., "--into", help="Where tools live: <into>/<name>/<version>."
    ),
    replace: bool = typer.Option(
        False, "--replace", help="Replace this version if it is installed."
    ),
    host: Optional[str] = _host(),
    verbose: int = _verbose(),
    version: Optional[bool] = _version(),
) -> None:
    """Install a tool."""
    from freva_client.tool_install import install

    logger.set_verbosity(verbose)
    installed = install(source, into, replace, host=host)
    print(f"{installed.name} {installed.version}: {installed.root}")


@tool_app.command(name="hide", help="Admins: hide a version of a tool, or show it.")
@exception_handler
def hide_cli(
    name: str = typer.Argument(..., help="The tool."),
    tool_version: str = typer.Argument(..., help="The version."),
    show: bool = typer.Option(False, "--show", help="Show it again."),
    host: Optional[str] = _host(),
    verbose: int = _verbose(),
    version: Optional[bool] = _version(),
) -> None:
    """Hide a tool version."""
    logger.set_verbosity(verbose)
    tools.hide(name, tool_version, hidden=not show, host=host)


@tool_app.command(name="exec", hidden=True, help="Run a tool's job (jobs only).")
def exec_cli(
    run_id: str = typer.Argument(..., help="The run."),
    host: str = typer.Option(..., "--host", help="The freva server."),
) -> None:
    """What a run's job runs: needs FREVA_RUN_TOKEN."""
    from freva_client.tool_exec import ExecError, exec_run

    try:
        code = exec_run(run_id, host)
    except ExecError as error:
        print(f"freva: {error}", file=sys.stderr)
        raise typer.Exit(70) from None
    raise typer.Exit(code)
