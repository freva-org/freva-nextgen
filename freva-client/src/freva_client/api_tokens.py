"""API tokens: create, list and revoke them, and keep them for later use.

An API token (``frvt_...``) acts as you for one freva server, with the
scopes you chose, until it expires or you revoke it. Creating, listing and
revoking tokens needs a normal login.

Which token a request uses:

1. ``FREVA_TOKEN`` from the environment (batch jobs),
2. the token stored for the server in the token store,
3. the normal OIDC login.

The token store is a JSON file with one token per server:
``~/.config/freva/api-tokens.json`` (``FREVA_TOKEN_STORE`` to put it
elsewhere). It must be yours and readable only by you (mode 600), like an
ssh key: otherwise its tokens are not used, with a warning, and requests
log in instead. Writing it sets the mode back to 600.
"""

import json
import os
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, cast

import appdirs
import requests
from py_oidc_auth_client import Token

from .utils import logger

__all__ = [
    "create_token",
    "forget_token",
    "list_tokens",
    "revoke_token",
    "stored_token",
]

ENV_TOKEN = "FREVA_TOKEN"
ENV_STORE = "FREVA_TOKEN_STORE"


def store_path() -> Path:
    """Where the token store is."""
    if os.getenv(ENV_STORE):
        return Path(os.environ[ENV_STORE]).expanduser()
    return Path(appdirs.user_config_dir("freva")) / "api-tokens.json"


def insecure(path: Path) -> Optional[str]:
    """Why ``path`` may not hold tokens, or ``None`` if it may."""
    if not hasattr(os, "getuid"):  # pragma: no cover (no POSIX owners)
        return None
    info = path.stat()
    if info.st_uid != os.getuid():
        return "it belongs to another user"
    if info.st_mode & 0o077:
        return "others may read or change it"
    return None


def _read(check: bool = True) -> Dict[str, Dict[str, Any]]:
    """The stored tokens; with ``check``, none if the file isn't private."""
    path = store_path()
    if not path.is_file():
        return {}
    problem = insecure(path) if check else None
    if problem:
        logger.warning(
            "Not using the API tokens in %s: %s. Make it yours and run "
            "`chmod 600 %s` to use them again.",
            path,
            problem,
            path,
        )
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def _write(data: Dict[str, Dict[str, Any]]) -> None:
    path = store_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    # created readable by the owner only, then moved over the old file
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    if hasattr(os, "fchmod"):  # the mode of open() only applies to new files
        os.fchmod(fd, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        json.dump(data, stream, indent=2)
    os.replace(tmp, path)


def _expired(entry: Dict[str, Any]) -> bool:
    expires = entry.get("expires_at")
    if not expires:
        return False
    return datetime.fromisoformat(expires).timestamp() <= time.time()


def stored_token(api_url: str) -> Optional[str]:
    """The API token to use for the server at ``api_url``, if any."""
    if os.getenv(ENV_TOKEN):
        return os.environ[ENV_TOKEN]
    entry = _read().get(api_url)
    if not entry or _expired(entry):
        return None
    return cast(str, entry["token"])


def as_token(api_token: str) -> Token:
    """An API token in the shape of a login token."""
    return Token(
        access_token=api_token,
        token_type="Bearer",
        expires=0,
        refresh_token="",
        refresh_expires=0,
        scope="",
        headers={"Authorization": f"Bearer {api_token}"},
    )


def _login(host: Optional[str]) -> tuple[str, Dict[str, str]]:
    """The server's API url and the headers of a normal login."""
    from .auth import authenticate
    from .utils.databrowser_utils import Config

    api_url = Config(host).api_url
    token = authenticate(host=api_url, api_token=False)
    return api_url, {"Authorization": f"Bearer {token['access_token']}"}


def _check(response: requests.Response) -> None:
    if response.ok:
        return
    try:
        detail = response.json().get("detail", response.text)
    except ValueError:
        detail = response.text
    raise ValueError(f"{response.status_code}: {detail}")


def create_token(
    name: str,
    scopes: Sequence[str] = ("search",),
    expires_in_days: Optional[int] = 30,
    service: bool = False,
    host: Optional[str] = None,
    store: bool = True,
) -> Dict[str, Any]:
    """Create an API token.

    Parameters
    ----------
    name: str
        What the token is for, e.g. ``"batch jobs"``.
    scopes: list of str, default: search
        What the token may do: search, zarr, userdata, flavours, plugins,
        admin.
    expires_in_days: int, default: 30
        Days until it expires; ``None`` (admins only): never.
    service: bool, default: False
        Admins: a search-only token for a website instead of one for you.
    host: str, optional
        The freva server; default: from the configuration.
    store: bool, default: True
        Keep the token in the token store, so that later requests to this
        server use it.

    Returns
    -------
    dict: The token (``token``) and its details. The token is only shown
    this once.

    Examples
    --------
    .. code-block:: python

        from freva_client.api_tokens import create_token
        token = create_token("batch jobs", scopes=["search", "zarr"])
    """
    api_url, headers = _login(host)
    body = {
        "name": name,
        "scopes": list(scopes),
        "expires_in_days": expires_in_days,
        "kind": "service" if service else "user",
    }
    response = requests.post(
        f"{api_url}/auth/v2/tokens", json=body, headers=headers, timeout=30
    )
    _check(response)
    created = cast(Dict[str, Any], response.json())
    if store and not service:
        data = _read(check=False)
        data[api_url] = {
            key: created[key] for key in ("id", "token", "name", "expires_at")
        }
        _write(data)
    return created


def list_tokens(
    host: Optional[str] = None,
    owner: Optional[str] = None,
    all_users: bool = False,
) -> List[Dict[str, Any]]:
    """Your API tokens (admins: ``owner``'s, or everyone's)."""
    api_url, headers = _login(host)
    params: Dict[str, Any] = {"all": all_users}
    if owner:
        params["owner"] = owner
    response = requests.get(
        f"{api_url}/auth/v2/tokens", params=params, headers=headers, timeout=30
    )
    _check(response)
    return cast(List[Dict[str, Any]], response.json())


def revoke_token(token_id: str, host: Optional[str] = None) -> None:
    """Revoke a token, and drop it from the token store."""
    api_url, headers = _login(host)
    response = requests.delete(
        f"{api_url}/auth/v2/tokens/{token_id}", headers=headers, timeout=30
    )
    _check(response)
    forget_token(api_url, token_id)


def forget_token(api_url: str, token_id: Optional[str] = None) -> bool:
    """Drop the stored token of a server (only if it has ``token_id``)."""
    data = _read(check=False)
    entry = data.get(api_url)
    if entry is None or (token_id is not None and entry.get("id") != token_id):
        return False
    del data[api_url]
    _write(data)
    return True
