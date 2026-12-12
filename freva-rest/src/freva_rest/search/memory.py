"""In-memory search backend, for unit tests and for trying things out.

It evaluates the neutral query model on plain dicts. It mimics what the
freva Solr schema does closely enough for tests (case insensitive facets,
globs, time and bbox relations), it is not a search engine: every query is
a scan.

Documents live in a process wide store keyed by url and collection, so
every backend made for the same url and collections sees the same data.
"""

from __future__ import annotations

import fnmatch
import itertools
import re
from datetime import datetime
from typing import (
    Any,
    AsyncIterator,
    ClassVar,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
)

from dateutil.parser import ParserError, parse

from ..projects.names import Collections
from .backend import register_backend
from .query import (
    SEQ,
    And,
    Contains,
    Exists,
    Node,
    Not,
    Or,
    Period,
    Phrase,
    Range,
    SearchRequest,
    SearchResponse,
    Shape,
    Term,
    parse_envelope,
    parse_interval,
)

Doc = Dict[str, Any]
_TOKEN = re.compile(r"[^\w*?]+")
_NOT_FACETS = frozenset({"bbox", "file_name"})


def _values(doc: Mapping[str, Any], name: str) -> List[Any]:
    value = doc.get(name)
    if value is None:
        return []
    return list(value) if isinstance(value, list) else [value]


def _when(value: str, upper: bool) -> Optional[datetime]:
    if value == "*":
        return None
    if re.fullmatch(r"-?\d{1,5}", value):
        # bare years, Solr knows year 0 and negative years, Python doesn't
        year = int(value)
        if year < 1:
            return datetime.min
        if year > 9999:
            return datetime.max
        if upper:
            return datetime(year, 12, 31, 23, 59, 59)
        return datetime(year, 1, 1)
    default = datetime(9999, 12, 31, 23, 59, 59) if upper else datetime(1, 1, 1)
    try:
        when: datetime = parse(value, default=default)
        return when.replace(tzinfo=None)
    except (ParserError, ValueError, OverflowError):
        return None


def _interval(value: Any) -> Optional[Tuple[datetime, datetime]]:
    parsed = parse_interval(value)
    if parsed is None:
        return None
    start, end = _when(parsed[0], False), _when(parsed[1], True)
    if (start is None and parsed[0] != "*") or (end is None and parsed[1] != "*"):
        return None
    return start or datetime.min, end or datetime.max


def _relates(
    doc: Tuple[float, float], query: Tuple[float, float], relation: str
) -> bool:
    """Relation of two 1d intervals ``(low, high)``."""
    if relation == "within":
        return query[0] <= doc[0] and doc[1] <= query[1]
    if relation == "contains":
        return doc[0] <= query[0] and query[1] <= doc[1]
    return doc[0] <= query[1] and query[0] <= doc[1]


def _term(value: Any, pattern: str) -> bool:
    text = str(value).lower()
    pattern = pattern.lower()
    if fnmatch.fnmatchcase(text, pattern):
        return True
    return any(fnmatch.fnmatchcase(t, pattern) for t in _TOKEN.split(text) if t)


def _compare(value: Any, bound: Any) -> int:
    try:
        left, right = float(value), float(bound)
    except (TypeError, ValueError):
        left, right = str(value).lower(), str(bound).lower()  # type: ignore
    return (left > right) - (left < right)


def _in_range(value: Any, node: Range) -> bool:
    interval = _interval(value) if node.field == "time" else None
    if interval is not None:
        low = _when(str(node.lower), False) if node.lower is not None else None
        high = _when(str(node.upper), True) if node.upper is not None else None
        return (high is None or interval[0] <= high) and (
            low is None or interval[1] >= low
        )
    if node.lower is not None:
        cmp = _compare(value, node.lower)
        if cmp < 0 or (cmp == 0 and not node.include_lower):
            return False
    if node.upper is not None:
        cmp = _compare(value, node.upper)
        if cmp > 0 or (cmp == 0 and not node.include_upper):
            return False
    return True


def matches(doc: Mapping[str, Any], node: Node) -> bool:
    """Whether ``doc`` matches the filter ``node``."""
    if isinstance(node, And):
        return all(matches(doc, p) for p in node.parts)
    if isinstance(node, Or):
        return any(matches(doc, p) for p in node.parts)
    if isinstance(node, Not):
        return not matches(doc, node.part)
    values = _values(doc, node.field)
    if isinstance(node, Exists):
        return bool(values)
    if isinstance(node, Term):
        return any(_term(v, node.value) for v in values)
    if isinstance(node, Phrase):
        if isinstance(node.value, str):
            return any(str(v).lower() == node.value.lower() for v in values)
        return any(str(v) == str(node.value) for v in values)
    if isinstance(node, Contains):
        return any(node.text.lower() in str(v).lower() for v in values)
    if isinstance(node, Range):
        return any(_in_range(v, node) for v in values)
    if isinstance(node, Period):
        query = (
            _when(node.start, False) or datetime.min,
            _when(node.end, True) or datetime.max,
        )
        for value in values:
            interval = _interval(value)
            if interval and _relates(interval, query, node.relation):  # type: ignore
                return True
        return False
    if isinstance(node, Shape):
        for value in values:
            box = parse_envelope(value)
            if box is None:
                continue
            min_lon, max_lon, max_lat, min_lat = box
            if _relates(
                (min_lon, max_lon), (node.min_lon, node.max_lon), node.relation
            ) and _relates(
                (min_lat, max_lat), (node.min_lat, node.max_lat), node.relation
            ):
                return True
        return False
    raise TypeError(f"Not a query node: {node!r}")  # pragma: no cover


def _sort_value(doc: Mapping[str, Any], name: str) -> Tuple[int, Any]:
    values = _values(doc, name)
    if not values:
        return (1, "")
    value = values[0]
    return (0, value if isinstance(value, (int, float)) else str(value))


def _facets(
    docs: Iterable[Mapping[str, Any]], names: Sequence[str]
) -> Dict[str, List[Tuple[str, int]]]:
    out: Dict[str, List[Tuple[str, int]]] = {}
    for name in names:
        counts: Dict[str, int] = {}
        for doc in docs:
            for value in _values(doc, name):
                key = str(value).lower() if isinstance(value, str) else str(value)
                counts[key] = counts.get(key, 0) + 1
        out[name] = sorted(counts.items())
    return out


class MemoryBackend:
    """Search a list of dicts held in memory."""

    _stores: ClassVar[Dict[Tuple[str, str], List[Doc]]] = {}
    _seq: ClassVar[itertools.count[int]] = itertools.count(1)

    def __init__(self, url: str, collections: Collections) -> None:
        self.url = url
        self.collections = collections

    @property
    def cache_key(self) -> str:
        """Identifies the index this backend reads."""
        return f"memory|{self.url}|{self.collections.files}|{self.collections.latest}"

    def _store(self, versions: bool) -> List[Doc]:
        name = self.collections.files if versions else self.collections.latest
        return self._stores.setdefault((self.url, name), [])

    def load(self, docs: Iterable[Mapping[str, Any]], *, versions: bool) -> None:
        """Put documents into one of the two collections, as they are."""
        store = self._store(versions)
        for doc in docs:
            store.append({**doc, SEQ: next(self._seq)})

    def clear(self) -> None:
        """Empty both collections."""
        self._store(True).clear()
        self._store(False).clear()

    def list_fields(self) -> List[str]:
        """Fields with list values, the facets of the documents."""
        names = {
            k
            for doc in self._store(False)
            for k, v in doc.items()
            if isinstance(v, list) and k not in _NOT_FACETS
        }
        return sorted(names)

    def _select(self, request: SearchRequest) -> List[Doc]:
        docs = [
            d
            for d in self._store(request.versions)
            if all(matches(d, f) for f in request.filters)
        ]
        for key in reversed(request.sort):
            docs.sort(
                key=lambda d, n=key.field: _sort_value(d, n),  # type: ignore
                reverse=key.descending,
            )
        return docs

    def _project(self, doc: Doc, fields: Sequence[str]) -> Doc:
        if not fields:
            return dict(doc)
        return {k: doc[k] for k in fields if k in doc}

    async def search(self, request: SearchRequest) -> SearchResponse:
        """Answer one request."""
        docs = self._select(request)
        if request.cursor is None:
            offset = request.start
        else:
            offset = int(request.cursor or 0)
        page = docs[offset : offset + request.rows]
        next_cursor: Optional[str] = None
        if request.cursor is not None and offset + len(page) < len(docs):
            next_cursor = str(offset + len(page))
        return SearchResponse(
            total=len(docs),
            docs=[self._project(d, request.fields) for d in page],
            facets=_facets(docs, request.facets),
            next_cursor=next_cursor,
        )

    async def iter_docs(self, request: SearchRequest) -> AsyncIterator[Doc]:
        """All matching documents."""
        for doc in self._select(request):
            yield self._project(doc, request.fields)

    async def add(self, docs: Sequence[Mapping[str, object]]) -> int:
        """Add documents to the latest collection."""
        self.load(docs, versions=False)
        return len(docs)

    async def delete(self, filters: Tuple[Node, ...]) -> None:
        """Delete the latest version documents matching all ``filters``."""
        store = self._store(False)
        store[:] = [d for d in store if not all(matches(d, f) for f in filters)]


register_backend("memory", MemoryBackend)
