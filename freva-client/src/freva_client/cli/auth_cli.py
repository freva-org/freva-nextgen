"""Command line interface for authentication."""

import json
from enum import Enum
from typing import List, Optional

import typer

from freva_client import authenticate
from freva_client.api_tokens import create_token, list_tokens, revoke_token
from freva_client.utils import exception_handler, logger

from .cli_utils import version_callback


class LoginFlow(str, Enum):
    """How ``freva-client auth`` logs in."""

    auto = "auto"
    device = "device"
    code = "code"


auth_app = typer.Typer(
    name="auth",
    help="Log in, and manage API tokens.",
    pretty_exceptions_short=False,
)
token_app = typer.Typer(
    name="token",
    help=(
        "Manage API tokens: long-lived tokens with chosen scopes for scripts "
        "and batch jobs. Needs a login."
    ),
    pretty_exceptions_short=False,
)
auth_app.add_typer(token_app, name="token")

HOST_HELP = (
    "Set the hostname of the databrowser, if not set (default) "
    "the hostname is read from a config file"
)


@auth_app.callback(invoke_without_command=True)
@exception_handler
def authenticate_cli(
    ctx: typer.Context,
    host: Optional[str] = typer.Option(
        None,
        "--host",
        help=(
            "Set the hostname of the databrowser, if not set (default) "
            "the hostname is read from a config file"
        ),
    ),
    token_file: str = typer.Option(
        "",
        "--token-file",
        envvar="OIDC_TOKEN_FILE",
        help=(
            "Instead of authenticating via code based authentication flow "
            "you can set the path to the json file that contains a "
            "`refresh token` containing a refresh_token key."
        ),
    ),
    force: bool = typer.Option(
        False,
        "--force",
        "-f",
        help="Force token recreation, even if current token is still valid.",
    ),
    scope: Optional[List[str]] = typer.Option(
        None,
        "--scope",
        "-s",
        help=(
            "Scope to request instead of the server's default ones. Repeat "
            "the option, or give several separated by spaces."
        ),
    ),
    flow: LoginFlow = typer.Option(
        LoginFlow.auto,
        "--flow",
        help=(
            "auto: the device flow, or the browser based code flow where "
            "the server has no device flow. device or code force one."
        ),
        case_sensitive=False,
    ),
    timeout: int = typer.Option(
        30,
        "--timeout",
        help="Set the timeout for login in secdonds, 0 for indefinite",
    ),
    verbose: int = typer.Option(0, "-v", help="Increase verbosity", count=True),
    version: Optional[bool] = typer.Option(
        False,
        "-V",
        "--version",
        help="Show version an exit",
        callback=version_callback,
    ),
) -> None:
    """Log in: create OAuth2 access and refresh token."""
    if ctx.invoked_subcommand is not None:
        return
    logger.set_verbosity(verbose)
    token = authenticate(
        token_file=token_file.strip() or None,
        host=host,
        force=force,
        timeout=timeout or None,
        scopes=" ".join(scope) if scope else None,
        flow=flow.value,
        api_token=False,
    )
    print(json.dumps(token, indent=3))


@token_app.command("create")
@exception_handler
def create_token_cli(
    name: str = typer.Argument(..., help="What the token is for."),
    scope: List[str] = typer.Option(
        ["search"],
        "--scope",
        "-s",
        help=(
            "What the token may do: search, zarr, userdata, flavours, "
            "plugins, admin. Repeat the option for several."
        ),
    ),
    expires: Optional[int] = typer.Option(
        30, "--expires", "-e", help="Days until the token expires."
    ),
    never_expires: bool = typer.Option(
        False, "--never-expires", help="Admins: a token that never expires."
    ),
    service: bool = typer.Option(
        False,
        "--service",
        help="Admins: a search-only token for a website, not stored.",
    ),
    store: bool = typer.Option(
        True,
        "--store/--no-store",
        help="Keep the token, so that later commands use it.",
    ),
    host: Optional[str] = typer.Option(None, "--host", help=HOST_HELP),
) -> None:
    """Create an API token. It is shown only once."""
    created = create_token(
        name,
        scopes=scope,
        expires_in_days=None if never_expires else expires,
        service=service,
        host=host,
        store=store,
    )
    print(json.dumps(created, indent=3))


@token_app.command("list")
@exception_handler
def list_tokens_cli(
    owner: Optional[str] = typer.Option(
        None, "--owner", help="Admins: the tokens of this user."
    ),
    all_users: bool = typer.Option(
        False, "--all", help="Admins: the tokens of every user."
    ),
    host: Optional[str] = typer.Option(None, "--host", help=HOST_HELP),
) -> None:
    """List your API tokens."""
    print(json.dumps(list_tokens(host, owner=owner, all_users=all_users), indent=3))


@token_app.command("revoke")
@exception_handler
def revoke_token_cli(
    token_id: str = typer.Argument(..., help="The id of the token."),
    host: Optional[str] = typer.Option(None, "--host", help=HOST_HELP),
) -> None:
    """Revoke an API token."""
    revoke_token(token_id, host=host)
    print(f"Revoked {token_id}.")
