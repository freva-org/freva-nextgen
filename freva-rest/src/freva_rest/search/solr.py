"""Apache Solr search backend.

``render`` and ``to_params`` are pure: they turn the neutral query model into
Solr filter strings and request parameters. ``SolrBackend`` does the HTTP.
"""

from __future__ import annotations

import re
from dataclasses import replace
from typing import (
    Any,
    AsyncIterator,
    Dict,
    Final,
    List,
    Literal,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    Union,
)

import httpx
import requests

from ..logger import logger
from ..projects.names import Collections
from .backend import BackendUnavailable, register_backend
from .query import (
    FIRST_PAGE,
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
    Scalar,
    SearchRequest,
    SearchResponse,
    Shape,
    SortKey,
    Term,
)

ESCAPE_CHARS: Final[Tuple[str, ...]] = (
    "+",
    "-",
    "&&",
    "||",
    "!",
    "(",
    ")",
    "{",
    "}",
    "[",
    "]",
    "^",
    "~",
    ":",
    "/",
)
"""Lucene special characters that are escaped in values. ``*`` and ``?``
are not: they are the globs of a ``Term``."""

FIELD_MAP: Final[Mapping[str, str]] = {SEQ: "_version_"}
"""Neutral pseudo fields -> Solr fields."""

UNIQUE_KEY: Final[str] = "file"
"""The uniqueKey of the freva Solr schema, cursor paging sorts on it."""

_OPS: Final[Mapping[str, str]] = {
    "intersects": "Intersects",
    "within": "Within",
    "contains": "Contains",
}
_PLAIN_BOUND = re.compile(r"^[\w.:+\-]+$")

Context = Literal["top", "and", "or", "not"]
"""Where a node is rendered: as a filter of its own, directly under an
``And``, directly under an ``Or``, or under a ``Not``."""


def escape(value: str) -> str:
    """Escape the Lucene special characters of a value."""
    for char in ESCAPE_CHARS:
        value = value.replace(char, f"\\{char}")
    return value


def solr_field(name: str) -> str:
    """The Solr field of a neutral field name."""
    return FIELD_MAP.get(name, name)


def _scalar(value: Scalar) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _bound(value: Optional[Scalar]) -> str:
    if value is None:
        return "*"
    text = _scalar(value)
    if _PLAIN_BOUND.match(text):
        return text
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'


def _group(parts: List[str], joiner: str, ctx: Context) -> str:
    body = f" {joiner} ".join(parts)
    return body if ctx == "top" else f"({body})"


def _same_field_terms(node: Or) -> Optional[str]:
    """The field if all parts are ``Term`` on one field, else ``None``."""
    fields = {p.field for p in node.parts if isinstance(p, Term)}
    if len(fields) == 1 and all(isinstance(p, Term) for p in node.parts):
        return fields.pop()
    return None


def render(node: Node, ctx: Context = "top") -> str:
    """Render ``node`` as a Solr (lucene parser) query string."""
    if isinstance(node, Term):
        return f"{solr_field(node.field)}:({escape(node.value)})"
    if isinstance(node, Phrase):
        if isinstance(node.value, str):
            value = escape(node.value.replace("\\", "\\\\")).replace('"', '\\"')
            return f'{solr_field(node.field)}:"{value}"'
        return f"{solr_field(node.field)}:{_scalar(node.value)}"
    if isinstance(node, Range):
        include_lower, include_upper = node.include_lower, node.include_upper
        # an open end takes the bracket of the closed one: {x TO *}
        if node.lower is None:
            include_lower = include_upper
        if node.upper is None:
            include_upper = include_lower
        left = "[" if include_lower else "{"
        right = "]" if include_upper else "}"
        return (
            f"{solr_field(node.field)}:{left}{_bound(node.lower)} "
            f"TO {_bound(node.upper)}{right}"
        )
    if isinstance(node, Contains):
        text = escape(node.text.replace("\\", "\\\\"))
        for char in ('"', " ", "*", "?"):
            text = text.replace(char, f"\\{char}")
        return f"{solr_field(node.field)}:*{text}*"
    if isinstance(node, Exists):
        return f"{solr_field(node.field)}:[* TO *]"
    if isinstance(node, Period):
        query = (
            f"{{!field f={solr_field(node.field)} op={_OPS[node.relation]}}}"
            f"[{node.start} TO {node.end}]"
        )
        # local params only work at the start of a query string
        return query if ctx == "top" else f'_query_:"{query}"'
    if isinstance(node, Shape):
        envelope = (
            f"ENVELOPE({node.min_lon!r},{node.max_lon!r},"
            f"{node.max_lat!r},{node.min_lat!r})"
        )
        return f'{solr_field(node.field)}:"{_OPS[node.relation]}({envelope})"'
    if isinstance(node, Not):
        inner = render(node.part, "not")
        if ctx in ("top", "and"):
            return f"-{inner}"
        # a purely negative sub query matches nothing in lucene
        return f"(*:* -{inner})"
    if isinstance(node, And):
        if not node.parts:
            return "*:*"
        if len(node.parts) == 1:
            return render(node.parts[0], ctx)
        parts = [render(p, "and") for p in node.parts]
        if ctx != "top" and all(isinstance(p, Not) for p in node.parts):
            parts.insert(0, "*:*")
        return _group(parts, "AND", ctx)
    if isinstance(node, Or):
        if not node.parts:
            return "-*:*" if ctx in ("top", "and") else "(*:* -*:*)"
        if len(node.parts) == 1:
            return render(node.parts[0], ctx)
        name = _same_field_terms(node)
        if name is not None:
            values = " OR ".join(
                escape(p.value) for p in node.parts if isinstance(p, Term)
            )
            return f"{solr_field(name)}:({values})"
        return _group([render(p, "or") for p in node.parts], "OR", ctx)
    raise TypeError(f"Not a query node: {node!r}")  # pragma: no cover


def _sort(keys: Sequence[SortKey]) -> str:
    return ",".join(
        f"{solr_field(k.field)} {'desc' if k.descending else 'asc'}" for k in keys
    )


def _selective(filters: Sequence[Node]) -> bool:
    """Whether the filters hold facet constraints (``Term`` nodes)."""
    stack: List[Node] = list(filters)
    while stack:
        node = stack.pop()
        if isinstance(node, Term):
            return True
        if isinstance(node, (And, Or)):
            stack.extend(node.parts)
        elif isinstance(node, Not):
            stack.append(node.part)
    return False


ParamValue = Union[str, List[str]]


def to_params(request: SearchRequest) -> Dict[str, ParamValue]:
    """The Solr ``select`` parameters of a request."""
    params: Dict[str, ParamValue] = {
        "q": "*:*",
        "wt": "json",
        "rows": str(request.rows),
    }
    filters = [render(f) for f in request.filters]
    if filters:
        params["fq"] = filters
    if request.fields:
        params["fl"] = ",".join(solr_field(f) for f in request.fields)
    if request.sort:
        params["sort"] = _sort(request.sort)
    if request.cursor is None:
        params["start"] = str(request.start)
    else:
        params["cursorMark"] = request.cursor or "*"
    if request.facets:
        params["facet"] = "true"
        params["facet.field"] = [solr_field(f) for f in request.facets]
        params["facet.sort"] = "index"
        params["facet.mincount"] = "1"
        params["facet.limit"] = "-1"
        # enum is faster for unfiltered queries, fc for filtered ones
        if not _selective(request.filters):
            params["facet.method"] = "enum"
    return params


def _to_doc(doc: Mapping[str, Any]) -> Dict[str, Any]:
    out = dict(doc)
    for neutral, native in FIELD_MAP.items():
        if native in out:
            out[neutral] = out.pop(native)
    return out


def from_solr(
    status: int, data: Mapping[str, Any], request: SearchRequest
) -> SearchResponse:
    """The neutral response of a Solr ``select`` answer."""
    response = data.get("response", {})
    facets: Dict[str, List[Tuple[str, int]]] = {}
    native = {solr_field(f): f for f in request.facets}
    for name, flat in data.get("facet_counts", {}).get("facet_fields", {}).items():
        facets[native.get(name, name)] = [
            (str(flat[i]), int(flat[i + 1])) for i in range(0, len(flat) - 1, 2)
        ]
    next_cursor: Optional[str] = data.get("nextCursorMark")
    sent = None if request.cursor is None else (request.cursor or "*")
    if next_cursor == sent:
        next_cursor = None
    return SearchResponse(
        status=status,
        total=int(response.get("numFound", 0)),
        docs=[_to_doc(d) for d in response.get("docs", [])],
        facets=facets,
        next_cursor=next_cursor,
    )


class SolrBackend:
    """Search in the Solr collections (or cores) ``collections`` at ``url``.

    Parameters
    ----------
    url:
        ``<scheme>://<host>:<port>`` of the Solr server.
    collections:
        The collections of all versions and of the latest versions.
    """

    timeout: httpx.Timeout = httpx.Timeout(30)

    def __init__(self, url: str, collections: Collections) -> None:
        self.url = url.rstrip("/")
        self.collections = collections

    @property
    def cache_key(self) -> str:
        """Identifies the index this backend reads."""
        return f"solr|{self.url}|{self.collections.files}|{self.collections.latest}"

    def _core_url(self, versions: bool) -> str:
        name = self.collections.files if versions else self.collections.latest
        return f"{self.url}/solr/{name}"

    def list_fields(self) -> List[str]:
        """The facet fields of the latest collection's schema."""
        url = f"{self._core_url(False)}/schema/fields"
        fields: List[str] = []
        try:
            for entry in requests.get(url, timeout=5).json().get("fields", []):
                if entry["type"] in ("extra_facet", "text_general") and entry[
                    "name"
                ] not in ("file_name", "file", "file_no_version"):
                    fields.append(entry["name"])
        except (
            requests.exceptions.ConnectionError,
            requests.exceptions.Timeout,
            requests.exceptions.JSONDecodeError,
        ) as error:  # pragma: no cover
            logger.error("Connection to %s failed: %s", url, error)
        return fields

    async def _post(self, url: str, **kwargs: Any) -> Tuple[int, Dict[str, Any]]:
        """POST to Solr; ``(status, json)``, an empty dict if not 2xx."""
        try:
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                response = await client.post(url, **kwargs)
        except httpx.HTTPError as error:
            logger.exception("Connection to %s failed: %s", url, error)
            raise BackendUnavailable("Could not connect to the search backend")
        if not 200 <= response.status_code < 300:
            logger.error(
                "Solr request to %s failed (%d): %s",
                url,
                response.status_code,
                response.text,
            )
            return response.status_code, {}
        return response.status_code, response.json()

    async def search(self, request: SearchRequest) -> SearchResponse:
        """Answer one request."""
        url = f"{self._core_url(request.versions)}/select"
        params = to_params(request)
        logger.info("Query %s with %s", url, params)
        status, data = await self._post(url, data=params)
        return from_solr(status, data, request)

    async def iter_docs(self, request: SearchRequest) -> AsyncIterator[Dict[str, Any]]:
        """All matching documents, paged with a Solr cursor."""
        sort = request.sort
        if not any(k.field == UNIQUE_KEY for k in sort):
            sort = (*sort, SortKey(UNIQUE_KEY))
        page = replace(request, sort=sort, start=0, cursor=FIRST_PAGE)
        while page.cursor is not None:
            response = await self.search(page)
            for doc in response.docs:
                yield doc
            page = replace(page, cursor=response.next_cursor if response.docs else None)

    async def add(self, docs: Sequence[Mapping[str, object]]) -> int:
        """Add documents to the latest collection, one by one."""
        base = self._core_url(False)
        added = 0
        for doc in docs:
            status, _ = await self._post(
                f"{base}/update/json?overwrite=false", json=[dict(doc)]
            )
            if 200 <= status < 300:
                added += 1
        if added:
            await self._post(f"{base}/update/json", json={"commit": {}})
        return added

    async def delete(self, filters: Tuple[Node, ...]) -> None:
        """Delete the latest version documents matching all ``filters``."""
        query = render(And(*filters))
        await self._post(
            f"{self._core_url(False)}/update/json?commit=true",
            json={"delete": {"query": query}},
        )


register_backend("solr", SolrBackend)
