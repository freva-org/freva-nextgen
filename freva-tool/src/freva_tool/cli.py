"""``freva-tool``: check a tool, try it locally, show its config file.

::

    freva-tool check [PATH]
    freva-tool try [PATH] variable=tas fps=12 --files input_files='data/*.nc'
    freva-tool config [PATH]
"""

import argparse
import sys
from pathlib import Path
from typing import List, Optional

from . import __version__
from .inputs import dump_config
from .local import ToolError, check, load, parse_files, parse_values, try_tool
from .manifest import ManifestError


def _check(args: argparse.Namespace) -> int:
    report = check(args.path)
    for problem in report.problems:
        print(f"error: {problem}", file=sys.stderr)
    for warning in report.warnings:
        print(f"warning: {warning}", file=sys.stderr)
    if not report.ok or (args.strict and report.warnings):
        return 1
    assert report.manifest is not None
    print(f"{report.manifest.name} {report.manifest.version}: ok")
    return 0


def _try(args: argparse.Namespace) -> int:
    values = parse_values(args.values)
    files = parse_files(args.files, Path.cwd())
    outcome = try_tool(args.path, values, files, args.output, use_pixi=not args.no_pixi)
    print(f"\nOutput: {outcome.output_dir}", file=sys.stderr)
    for result in outcome.results:
        caption = f"  ({result['caption']})" if result["caption"] else ""
        where = "  -> databrowser" if result["facets"] is not None else ""
        print(
            f"  {result['type']:<6} {result['path']}{caption}{where}", file=sys.stderr
        )
    if outcome.problem:
        print(f"error: {outcome.problem}", file=sys.stderr)
        return outcome.exit_code or 1
    print(f"Exit code: {outcome.exit_code}", file=sys.stderr)
    return outcome.exit_code


def _config(args: argparse.Namespace) -> int:
    _, manifest = load(args.path)
    print(dump_config(manifest), end="")
    return 0


def parser() -> argparse.ArgumentParser:
    """The command line."""
    main_parser = argparse.ArgumentParser(
        prog="freva-tool",
        description="Check a Freva tool, and try it without a Freva server.",
    )
    main_parser.add_argument("--version", action="version", version=__version__)
    commands = main_parser.add_subparsers(dest="command", required=True)

    path_help = "The tool's directory or manifest (default: here)."
    check_cmd = commands.add_parser(
        "check", help="Check the tool's manifest and files."
    )
    check_cmd.add_argument(
        "path", nargs="?", type=Path, default=Path("."), help=path_help
    )
    check_cmd.add_argument("--strict", action="store_true", help="Warnings fail too.")
    check_cmd.set_defaults(func=_check)

    try_cmd = commands.add_parser(
        "try",
        help="Run the tool locally, as a Freva server's job would.",
        description=(
            "Run the tool locally. Parameters are key=value (a key given twice "
            "makes a list); the files of each search are given with --files, "
            "since there is no server to search."
        ),
    )
    try_cmd.add_argument(
        "path", nargs="?", type=Path, default=Path("."), help=path_help
    )
    try_cmd.add_argument("values", nargs="*", help="Parameters: key=value.")
    try_cmd.add_argument(
        "-f",
        "--files",
        action="append",
        default=[],
        metavar="RESULT=PATH",
        help="Files of a search, e.g. input_files='data/*.nc' (repeatable).",
    )
    try_cmd.add_argument(
        "-o",
        "--output",
        type=Path,
        help="The output directory (default: ./freva-runs/<run>).",
    )
    try_cmd.add_argument(
        "--no-pixi",
        action="store_true",
        help="Don't run through `pixi run`, even with a pixi environment.",
    )
    try_cmd.set_defaults(func=_try)

    config_cmd = commands.add_parser(
        "config", help="Print a config file with the parameters' defaults and help."
    )
    config_cmd.add_argument(
        "path", nargs="?", type=Path, default=Path("."), help=path_help
    )
    config_cmd.set_defaults(func=_config)
    return main_parser


def main(argv: Optional[List[str]] = None) -> int:
    """Run ``freva-tool``."""
    args = parser().parse_args(argv)
    # `try` takes its path optionally before key=value pairs
    if args.command == "try" and "=" in str(args.path):
        args.values.insert(0, str(args.path))
        args.path = Path(".")
    try:
        return int(args.func(args))
    except (ToolError, ManifestError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
