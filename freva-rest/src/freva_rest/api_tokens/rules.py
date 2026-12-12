"""API tokens: format, stored record and the rules for creating them. Pure.

An API token is ``frvt_<id>_<secret>``. The ``<id>`` (12 hex characters)
finds the record and shows up in listings; the record holds the SHA-256
hash of the whole token, never the token.

Creation rules:

- Only a user with an OIDC login creates, lists and revokes tokens; a
  token can't make tokens.
- A token can't have scopes its creator doesn't have.
- User tokens expire after at most ``max_days``; with the ``admin`` scope
  after at most ``admin_max_days``.
- Only admins may create tokens that never expire, and never with the
  ``admin`` scope.
- Service tokens (kind ``service``) are created by admins and have only
  ``search``: they are for websites that anyone may search through.
"""

import hmac
import re
import secrets
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import FrozenSet, Literal, Optional, Tuple

from ..projects.access import ADMIN, SCOPES, SERVICE_SCOPES, Principal, hash_token

TOKEN_PREFIX = "frvt_"
_TOKEN = re.compile(r"^frvt_([0-9a-f]{12})_[A-Za-z0-9_-]{20,}$")

Kind = Literal["user", "service"]


class TokenRuleError(ValueError):
    """A token request breaks a creation rule."""


def is_api_token(token: str) -> bool:
    """Whether a bearer token looks like an API token."""
    return token.startswith(TOKEN_PREFIX)


def new_token() -> Tuple[str, str]:
    """A new ``(id, token)``."""
    token_id = secrets.token_hex(6)
    return token_id, f"{TOKEN_PREFIX}{token_id}_{secrets.token_urlsafe(32)}"


def token_id(token: str) -> Optional[str]:
    """The id of a well-formed API token, else ``None``."""
    match = _TOKEN.match(token)
    return match.group(1) if match else None


@dataclass(frozen=True)
class ApiToken:
    """The stored record of a token."""

    id: str
    hash: str = field(repr=False)
    owner: str
    """The user who created it."""

    project: str
    kind: Kind
    name: str
    scopes: Tuple[str, ...]
    roles: Tuple[str, ...]
    """The owner's roles when the token was made."""

    created_at: datetime
    expires_at: Optional[datetime]
    system_user: str = ""
    """The owner's system account when the token was made (for zarr)."""

    def matches(self, token: str) -> bool:
        """Whether ``token`` is this token (constant time)."""
        return hmac.compare_digest(hash_token(token), self.hash)

    def expired(self, now: datetime) -> bool:
        """Whether the token has expired at ``now``."""
        return self.expires_at is not None and self.expires_at <= now

    def principal(self) -> Principal:
        """The caller a request with this token acts as."""
        return Principal(
            name=f"service:{self.name}" if self.kind == "service" else self.owner,
            roles=frozenset(self.roles),
            service=self.kind == "service",
            scopes=frozenset(self.scopes),
            project=self.project,
        )


@dataclass(frozen=True)
class Limits:
    """How long tokens may live, in days."""

    max_days: int = 365
    admin_max_days: int = 30


@dataclass(frozen=True)
class TokenRequest:
    """What a user asks for."""

    name: str
    scopes: FrozenSet[str]
    expires_in_days: Optional[int]
    """``None``: never expires (admins only)."""

    kind: Kind = "user"


def check_request(request: TokenRequest, creator: Principal, limits: Limits) -> None:
    """Raise :class:`TokenRuleError` if ``creator`` may not make the token."""
    if not 0 < len(request.name.strip()) <= 64:
        raise TokenRuleError("The name must have 1 to 64 characters.")
    unknown = sorted(request.scopes - set(SCOPES))
    if unknown:
        raise TokenRuleError(f"Unknown scopes: {', '.join(unknown)}.")
    if not request.scopes:
        raise TokenRuleError("A token needs at least one scope.")
    missing = sorted(request.scopes - creator.scopes)
    if missing:
        raise TokenRuleError(
            f"You can't grant scopes you don't have: {', '.join(missing)}."
        )
    if request.kind == "service":
        if not creator.admin:
            raise TokenRuleError("Only admins create service tokens.")
        if not request.scopes <= SERVICE_SCOPES:
            raise TokenRuleError("Service tokens can only search.")
    days = request.expires_in_days
    if days is None:
        if not creator.admin:
            raise TokenRuleError("Your tokens must expire.")
        if ADMIN in request.scopes:
            raise TokenRuleError("Tokens with the admin scope must expire.")
        return
    if days < 1:
        raise TokenRuleError("A token must live at least one day.")
    cap = limits.admin_max_days if ADMIN in request.scopes else limits.max_days
    if days > cap:
        raise TokenRuleError(f"This token may live at most {cap} days.")


def make_record(
    request: TokenRequest,
    creator: Principal,
    project: str,
    system_user: str,
    now: Optional[datetime] = None,
) -> Tuple[ApiToken, str]:
    """A new record and its token; call :func:`check_request` first."""
    now = now or datetime.now(timezone.utc)
    new_id, token = new_token()
    expires = (
        None
        if request.expires_in_days is None
        else now + timedelta(days=request.expires_in_days)
    )
    record = ApiToken(
        id=new_id,
        hash=hash_token(token),
        owner=creator.name,
        project=project,
        kind=request.kind,
        name=request.name.strip(),
        scopes=tuple(sorted(request.scopes)),
        roles=tuple(sorted(creator.roles)),
        created_at=now,
        expires_at=expires,
        system_user=system_user if request.kind == "user" else "",
    )
    return record, token
