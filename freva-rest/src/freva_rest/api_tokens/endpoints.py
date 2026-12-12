"""Create, list and revoke API tokens.

All three need an OIDC login: a token can't make, see or revoke tokens.
Tokens belong to the project of the host they were created on.
"""

from datetime import datetime
from typing import Annotated, List, Literal, Optional

from fastapi import Depends, HTTPException, Path, Query, status
from pydantic import BaseModel, Field

from freva_rest.context import Access, login_access, token_store
from freva_rest.rest import app

from ..projects.access import SCOPES
from .rules import (
    ApiToken,
    Limits,
    TokenRequest,
    TokenRuleError,
    check_request,
    make_record,
)

PATH = "/api/freva-nextgen/auth/v2/tokens"


class TokenCreate(BaseModel):
    """What the new token may do and how long it lives."""

    name: Annotated[str, Field(description="What the token is for.", examples=["ci"])]
    scopes: Annotated[
        List[str],
        Field(
            description=f"What the token may do: {', '.join(SCOPES)}.",
            examples=[["search", "zarr"]],
        ),
    ]
    expires_in_days: Annotated[
        Optional[int],
        Field(
            description=(
                "Days until the token expires. Only admins may leave it out, "
                "and never for tokens with the admin scope."
            ),
            examples=[30],
        ),
    ] = None
    kind: Annotated[
        Literal["user", "service"],
        Field(
            description=(
                "user: acts as you. service (admins only): a search-only "
                "token for a website."
            )
        ),
    ] = "user"


class TokenInfo(BaseModel):
    """A token, without its secret."""

    id: str
    name: str
    owner: str
    project: str
    kind: str
    scopes: List[str]
    created_at: datetime
    expires_at: Optional[datetime]


class NewToken(TokenInfo):
    """A new token: the only time its secret is shown."""

    token: Annotated[str, Field(description="The token. It is not stored.")]


def info(record: ApiToken) -> TokenInfo:
    """The public view of a record."""
    return TokenInfo(
        id=record.id,
        name=record.name,
        owner=record.owner,
        project=record.project,
        kind=record.kind,
        scopes=list(record.scopes),
        created_at=record.created_at,
        expires_at=record.expires_at,
    )


@app.post(
    PATH,
    tags=["Authentication"],
    status_code=status.HTTP_201_CREATED,
    response_model=NewToken,
    responses={
        401: {"description": "Not logged in."},
        403: {"description": "A token, not a login, or no access to the project."},
        422: {"description": "The token breaks a rule (scopes, lifetime)."},
    },
)
async def create_token(
    body: TokenCreate, access: Access = Depends(login_access)
) -> NewToken:
    """Create an API token for the project of this host.

    Use it as ``Authorization: Bearer <token>``, e.g. in batch jobs. The
    token is shown once; keep it like a password.
    """
    request = TokenRequest(
        name=body.name,
        scopes=frozenset(body.scopes),
        expires_in_days=body.expires_in_days,
        kind=body.kind,
    )
    config = access.ctx.config
    limits = Limits(config.token_max_days, config.admin_token_max_days)
    try:
        check_request(request, access.principal, limits)
    except TokenRuleError as error:
        raise HTTPException(status_code=422, detail=str(error)) from None
    record, token = make_record(
        request,
        access.principal,
        access.ctx.project.id,
        await access.system_username(),
    )
    await token_store().add(record)
    return NewToken(**info(record).model_dump(), token=token)


@app.get(
    PATH,
    tags=["Authentication"],
    response_model=List[TokenInfo],
    responses={403: {"description": "A token, not a login; or not an admin."}},
)
async def list_tokens(
    access: Access = Depends(login_access),
    owner: Annotated[
        Optional[str],
        Query(description="Admins: the tokens of this user."),
    ] = None,
    all_users: Annotated[
        bool,
        Query(alias="all", description="Admins: the tokens of every user."),
    ] = False,
) -> List[TokenInfo]:
    """Your API tokens, in all projects."""
    if (owner or all_users) and not access.admin:
        raise HTTPException(status_code=403, detail="Only admins see other tokens.")
    who = None if all_users else (owner or access.principal.name)
    return [info(record) for record in await token_store().list(owner=who)]


@app.delete(
    f"{PATH}/{{token_id}}",
    tags=["Authentication"],
    status_code=status.HTTP_204_NO_CONTENT,
    responses={
        403: {"description": "A token, not a login."},
        404: {"description": "No such token of yours."},
    },
)
async def revoke_token(
    token_id: Annotated[str, Path(description="The id of the token.")],
    access: Access = Depends(login_access),
) -> None:
    """Revoke one of your tokens; admins may revoke any."""
    store = token_store()
    record = await store.get(token_id)
    if record is None or (record.owner != access.principal.name and not access.admin):
        raise HTTPException(status_code=404, detail="No such token.")
    await store.delete(token_id)
