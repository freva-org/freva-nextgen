"""API tokens in Mongo (the deployment's shared database).

One document per token, ``_id`` is the token id. Mongo deletes expired
tokens itself (TTL index on ``expires_at``; tokens without it never
expire). Lookups are cached for :data:`CACHE_SECONDS`, so a revoked token
may keep working that long on other workers.
"""

from datetime import timezone
from typing import Any, Dict, List, Mapping, Optional

from cachetools import TTLCache
from pymongo.asynchronous.collection import AsyncCollection

from .rules import ApiToken

COLLECTION = "api_tokens"
CACHE_SECONDS = 60

_cache: TTLCache[str, Optional[ApiToken]] = TTLCache(maxsize=4096, ttl=CACHE_SECONDS)


def to_document(record: ApiToken) -> Dict[str, Any]:
    """The Mongo document of a record."""
    return {
        "_id": record.id,
        "hash": record.hash,
        "owner": record.owner,
        "project": record.project,
        "kind": record.kind,
        "name": record.name,
        "scopes": list(record.scopes),
        "roles": list(record.roles),
        "created_at": record.created_at,
        "expires_at": record.expires_at,
        "system_user": record.system_user,
    }


def _utc(value: Any) -> Any:
    # Mongo hands datetimes back without a time zone; they are UTC
    if value is not None and value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


def from_document(doc: Mapping[str, Any]) -> ApiToken:
    """The record of a Mongo document."""
    return ApiToken(
        id=doc["_id"],
        hash=doc["hash"],
        owner=doc["owner"],
        project=doc["project"],
        kind=doc["kind"],
        name=doc["name"],
        scopes=tuple(doc["scopes"]),
        roles=tuple(doc["roles"]),
        created_at=_utc(doc["created_at"]),
        expires_at=_utc(doc.get("expires_at")),
        system_user=doc.get("system_user", ""),
    )


class TokenStore:
    """Read and write token records."""

    def __init__(self, collection: AsyncCollection[Any]) -> None:
        self.collection = collection

    async def create_indexes(self) -> None:
        """The TTL index that lets Mongo delete expired tokens."""
        await self.collection.create_index("expires_at", expireAfterSeconds=0)
        await self.collection.create_index("owner")

    async def add(self, record: ApiToken) -> None:
        """Store a new token."""
        await self.collection.insert_one(to_document(record))

    async def get(self, token_id: str) -> Optional[ApiToken]:
        """The record of ``token_id``, cached."""
        if token_id in _cache:
            return _cache[token_id]
        doc = await self.collection.find_one({"_id": token_id})
        record = from_document(doc) if doc else None
        _cache[token_id] = record
        return record

    async def list(self, owner: Optional[str] = None) -> List[ApiToken]:
        """Tokens of ``owner`` (``None``: everyone's), newest first."""
        query: Dict[str, Any] = {} if owner is None else {"owner": owner}
        cursor = self.collection.find(query).sort("created_at", -1)
        return [from_document(doc) async for doc in cursor]

    async def delete(self, token_id: str) -> None:
        """Revoke a token."""
        await self.collection.delete_one({"_id": token_id})
        _cache.pop(token_id, None)
