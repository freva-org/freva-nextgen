"""Tools, runs and gateway tokens in Mongo.

Per project (its own database): ``tools`` (the catalogue, one document per
``name@version``), ``runs``, ``run_output`` (one document per chunk of
output) and ``run_previews`` (small images of results). Per deployment
(the shared database): ``gateway_tokens``, each user's jobgate token,
encrypted (:mod:`.secret`).
"""

from datetime import datetime, timezone
from typing import Any, AsyncIterator, Dict, List, Mapping, Optional

from packaging.version import Version
from pymongo import ASCENDING, DESCENDING, ReturnDocument
from pymongo.asynchronous.collection import AsyncCollection
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import BulkWriteError, DuplicateKeyError

from freva_tool.manifest import Manifest

from ..projects.names import MongoCollections

OUTPUT: str = "run_output"
PREVIEWS: str = "run_previews"
GATEWAY_TOKENS: str = "gateway_tokens"


def utc(value: Any) -> Any:
    """Mongo hands datetimes back without a time zone; they are UTC."""
    if isinstance(value, datetime) and value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


def _utc_doc(doc: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if doc is None:
        return None
    return {key: utc(value) for key, value in doc.items()}


class ToolExists(ValueError):
    """This version of the tool is registered already."""


class ToolStore:
    """The catalogue of a project."""

    def __init__(self, db: AsyncDatabase[Any]) -> None:
        self.collection: AsyncCollection[Any] = db[MongoCollections.TOOLS]

    async def create_indexes(self) -> None:
        """Lookups by name."""
        await self.collection.create_index("name")

    async def register(
        self, manifest: Manifest, text: str, source: str, by: str, replace: bool
    ) -> Dict[str, Any]:
        """Store a manifest; ``replace`` overwrites the same version."""
        doc = {
            "_id": f"{manifest.name}@{manifest.version}",
            "name": manifest.name,
            "version": manifest.version,
            "manifest": manifest.model_dump(mode="json"),
            "text": text,
            "source": source,
            "registered_by": by,
            "registered_at": datetime.now(timezone.utc),
            "hidden": False,
        }
        if replace:
            await self.collection.replace_one({"_id": doc["_id"]}, doc, upsert=True)
        else:
            try:
                await self.collection.insert_one(doc)
            except DuplicateKeyError:
                raise ToolExists(doc["_id"]) from None
        return doc

    async def versions(self, name: str, hidden: bool = False) -> List[Dict[str, Any]]:
        """Every version of a tool, newest first."""
        query: Dict[str, Any] = {"name": name}
        if not hidden:
            query["hidden"] = False
        docs = [d async for d in self.collection.find(query)]
        return sorted(docs, key=lambda d: Version(d["version"]), reverse=True)

    async def get(
        self, name: str, version: Optional[str] = None, hidden: bool = False
    ) -> Optional[Dict[str, Any]]:
        """A version of a tool; without ``version`` the newest one."""
        if version is not None:
            doc = await self.collection.find_one({"_id": f"{name}@{version}"})
            if doc is None or (doc["hidden"] and not hidden):
                return None
            return _utc_doc(doc)
        versions = await self.versions(name, hidden)
        return _utc_doc(versions[0]) if versions else None

    async def latest(self, hidden: bool = False) -> List[Dict[str, Any]]:
        """The newest version of every tool, by name."""
        query: Dict[str, Any] = {} if hidden else {"hidden": False}
        newest: Dict[str, Dict[str, Any]] = {}
        async for doc in self.collection.find(query):
            known = newest.get(doc["name"])
            if known is None or Version(doc["version"]) > Version(known["version"]):
                newest[doc["name"]] = doc
        return [_utc_doc(newest[n]) or {} for n in sorted(newest)]

    async def set_hidden(self, name: str, version: str, hidden: bool) -> bool:
        """Hide or show a version; whether it exists."""
        result = await self.collection.update_one(
            {"_id": f"{name}@{version}"}, {"$set": {"hidden": hidden}}
        )
        return result.matched_count == 1


class RunStore:
    """The runs of a project, their output and previews."""

    def __init__(self, db: AsyncDatabase[Any]) -> None:
        self.runs: AsyncCollection[Any] = db[MongoCollections.RUNS]
        self.output: AsyncCollection[Any] = db[OUTPUT]
        self.previews: AsyncCollection[Any] = db[PREVIEWS]

    async def create_indexes(self) -> None:
        """The history's lookups; output in order and without duplicates."""
        await self.runs.create_index([("owner", ASCENDING), ("created_at", DESCENDING)])
        await self.runs.create_index("status")
        await self.output.create_index(
            [("run", ASCENDING), ("seq", ASCENDING)], unique=True
        )
        await self.previews.create_index("run")

    async def add(self, run: Dict[str, Any]) -> None:
        """Store a new run."""
        await self.runs.insert_one(run)

    async def get(self, run_id: str) -> Optional[Dict[str, Any]]:
        """A run."""
        return _utc_doc(await self.runs.find_one({"_id": run_id}))

    async def update(
        self,
        run_id: str,
        changes: Mapping[str, Any],
        when: Optional[Mapping[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        """Change a run (if it matches ``when``); the run after the change."""
        query: Dict[str, Any] = {"_id": run_id, **(when or {})}
        doc = await self.runs.find_one_and_update(
            query,
            {"$set": {**changes, "updated_at": datetime.now(timezone.utc)}},
            return_document=ReturnDocument.AFTER,
        )
        return _utc_doc(doc)

    async def find(
        self, query: Mapping[str, Any], limit: int, skip: int = 0
    ) -> List[Dict[str, Any]]:
        """Runs matching ``query``, newest first."""
        cursor = (
            self.runs.find(query).sort("created_at", DESCENDING).skip(skip).limit(limit)
        )
        return [_utc_doc(doc) or {} async for doc in cursor]

    async def count(self, query: Mapping[str, Any]) -> int:
        """How many runs match."""
        return int(await self.runs.count_documents(query))

    async def active(self, older_than: datetime) -> List[Dict[str, Any]]:
        """Runs that may have ended without saying so, not looked at since
        ``older_than``; and those that ended by a signal."""
        query = {
            "job.id": {"$exists": True},
            "updated_at": {"$lt": older_than},
            "$or": [
                {"status": {"$in": ["submitting", "queued", "running"]}},
                {"refine": True},
            ],
        }
        return [_utc_doc(doc) or {} async for doc in self.runs.find(query)]

    # --- output -------------------------------------------------------------

    async def add_output(self, run_id: str, chunks: List[Dict[str, Any]]) -> int:
        """Store chunks (sent again: ignored); how many were new."""
        if not chunks:
            return 0
        docs = [{"run": run_id, **chunk} for chunk in chunks]
        try:
            result = await self.output.insert_many(docs, ordered=False)
            return len(result.inserted_ids)
        except BulkWriteError as error:
            return int(error.details.get("nInserted", 0))

    async def output_after(
        self, run_id: str, after: int, limit: int = 1000
    ) -> List[Dict[str, Any]]:
        """Chunks with a ``seq`` above ``after``, in order."""
        cursor = (
            self.output.find(
                {"run": run_id, "seq": {"$gt": after}}, {"_id": 0, "run": 0}
            )
            .sort("seq", ASCENDING)
            .limit(limit)
        )
        return [_utc_doc(doc) or {} async for doc in cursor]

    async def iter_output(self, run_id: str) -> AsyncIterator[Dict[str, Any]]:
        """Every chunk, in order."""
        cursor = self.output.find({"run": run_id}, {"_id": 0, "run": 0}).sort(
            "seq", ASCENDING
        )
        async for doc in cursor:
            yield _utc_doc(doc) or {}

    # --- previews -------------------------------------------------------------

    async def set_preview(
        self, run_id: str, index: int, media_type: str, data: bytes
    ) -> None:
        """Store the preview of result ``index``."""
        await self.previews.replace_one(
            {"_id": f"{run_id}:{index}"},
            {
                "_id": f"{run_id}:{index}",
                "run": run_id,
                "type": media_type,
                "data": data,
            },
            upsert=True,
        )

    async def preview(self, run_id: str, index: int) -> Optional[Dict[str, Any]]:
        """The preview of result ``index``."""
        return await self.previews.find_one({"_id": f"{run_id}:{index}"})


class GatewayTokenStore:
    """Each user's jobgate token, sealed; one per user and jobgate."""

    def __init__(self, collection: AsyncCollection[Any]) -> None:
        self.collection = collection

    async def create_indexes(self) -> None:
        """Mongo drops expired tokens itself."""
        await self.collection.create_index("expires_at", expireAfterSeconds=0)

    @staticmethod
    def key(user: str, jobgate: str) -> str:
        """The record's id."""
        return f"{user} {jobgate}"

    async def get(self, user: str, jobgate: str) -> Optional[Dict[str, Any]]:
        """The record of ``user`` at ``jobgate``."""
        return _utc_doc(
            await self.collection.find_one({"_id": self.key(user, jobgate)})
        )

    async def put(
        self,
        user: str,
        jobgate: str,
        token_id: str,
        sealed: str,
        expires_at: datetime,
    ) -> None:
        """Store (or replace) the record of ``user`` at ``jobgate``."""
        key = self.key(user, jobgate)
        await self.collection.replace_one(
            {"_id": key},
            {
                "_id": key,
                "user": user,
                "jobgate": jobgate,
                "token_id": token_id,
                "sealed": sealed,
                "expires_at": expires_at,
                "created_at": datetime.now(timezone.utc),
            },
            upsert=True,
        )

    async def delete(self, user: str, jobgate: str) -> None:
        """Forget the token of ``user`` at ``jobgate``."""
        await self.collection.delete_one({"_id": self.key(user, jobgate)})
