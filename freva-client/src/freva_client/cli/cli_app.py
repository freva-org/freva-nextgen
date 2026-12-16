"""Freva the Free Evaluation System command line interface."""

import os
from typing import Optional

import typer

from freva_client.utils import logger

from .auth_cli import auth_app
from .cli_utils import APP_NAME, version_callback
from .databrowser_cli import databrowser_app
from .tool_cli import tool_app
from .zarr_cli import zarr_app

if os.getenv("FREVA_NO_RICH_PANELS", "0") == "1":
    typer.core.rich = None  # type: ignore

app = typer.Typer(
    name=APP_NAME,
    help=__doc__,
    add_completion=True,
    callback=logger.set_cli,
)


@app.callback()
def main(
    version: Optional[bool] = typer.Option(
        None,
        "--version",
        "-V",
        help="Show version and exit",
        callback=version_callback,
        is_eager=True,
    ),
) -> None:
    """The main cli app."""


app.add_typer(databrowser_app, name="databrowser")
app.add_typer(zarr_app, name="zarr-utils")
app.add_typer(auth_app, name="auth")
app.add_typer(tool_app, name="tool")
