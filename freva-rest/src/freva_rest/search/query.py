"""The backend neutral search query model.

Everything that asks the search index a question builds these objects; only
a backend (``freva_rest.search.solr``, ``freva_rest.search.memory``) turns
them into its own query language. Nothing in here knows about Solr syntax,
URLs or HTTP.

A filter is a small boolean expression tree. The leaves are:

``Term``
    The facet match of the databrowser: the value may hold the glob
    characters ``*`` and ``?``, matching is case insensitive.
``Phrase``
    An exact value match.
``Range``
    An ordered range, either side may be open.
``Contains``
    A substring match, used by the STAC free text search.
``Exists``
    The field has any value.
``Period``
    A time interval against the ``time`` range of a document.
``Shape``
    A lon/lat box against the ``bbox`` of a document.

``And``, ``Or`` and ``Not`` combine them. All nodes are frozen and hashable,
so a request can be used as a cache key.

Documents keep the representation the index has always handed out, it is
part of the public API: ``time`` is ``"[<start> TO <end>]"`` and ``bbox`` is
``"ENVELOPE(<min_lon>, <max_lon>, <max_lat>, <min_lat>)"``. Every backend has
to return these two fields in that form.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Dict, Final, List, Literal, Optional, Tuple, Union

Relation = Literal["intersects", "within", "contains"]
"""How a ``Period`` or ``Shape`` relates to the document's own extent:
``intersects``: any overlap, ``within``: the document lies inside the
query extent, ``contains``: the document covers the whole query extent."""

Scalar = Union[str, int, float, bool]

SEQ: Final[str] = "_seq"
"""Pseudo field: a unique, sortable sequence number of a document.

It is what the STAC API uses as item id and pagination pivot. Backends map
it to whatever they have (Solr: ``_version_``) and return it under this name.
"""

FIRST_PAGE: Final[str] = ""
"""The cursor value that starts cursor based paging."""

_FIELD_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TIME_BOUND = re.compile(r"^[\w:.+\-*]+$")


class InvalidField(ValueError):
    """A field name that cannot be a field of the search index."""


def check_field(name: str) -> str:
    """Return ``name`` if it is a valid field name, raise otherwise.

    Field names end up in the backend's query language, so they are checked
    where the node is made, not trusted to the renderer.
    """
    if name != SEQ and not _FIELD_NAME.match(name):
        raise InvalidField(f"Invalid search field: {name!r}")
    return name


@dataclass(frozen=True)
class Term:
    """Case insensitive match of ``value``, ``*`` and ``?`` are globs."""

    field: str
    value: str

    def __post_init__(self) -> None:
        check_field(self.field)


@dataclass(frozen=True)
class Phrase:
    """Exact match of ``value``."""

    field: str
    value: Scalar

    def __post_init__(self) -> None:
        check_field(self.field)


@dataclass(frozen=True)
class Range:
    """``lower <= field <= upper``; ``None`` is an open end."""

    field: str
    lower: Optional[Scalar] = None
    upper: Optional[Scalar] = None
    include_lower: bool = True
    include_upper: bool = True

    def __post_init__(self) -> None:
        check_field(self.field)


@dataclass(frozen=True)
class Contains:
    """The field value contains ``text``."""

    field: str
    text: str

    def __post_init__(self) -> None:
        check_field(self.field)


@dataclass(frozen=True)
class Exists:
    """The field has a value."""

    field: str

    def __post_init__(self) -> None:
        check_field(self.field)


@dataclass(frozen=True)
class Period:
    """A time interval, ISO-8601 strings, compared with the ``time`` field."""

    start: str
    end: str
    relation: Relation = "intersects"
    field: str = "time"

    def __post_init__(self) -> None:
        check_field(self.field)
        for bound in (self.start, self.end):
            if not _TIME_BOUND.match(bound):
                raise ValueError(f"Invalid time: {bound!r}")


@dataclass(frozen=True)
class Shape:
    """A lon/lat box, compared with the ``bbox`` field."""

    min_lon: float
    max_lon: float
    min_lat: float
    max_lat: float
    relation: Relation = "intersects"
    field: str = "bbox"

    def __post_init__(self) -> None:
        check_field(self.field)


@dataclass(frozen=True, init=False)
class And:
    """All parts match. ``And()`` matches every document."""

    parts: Tuple["Node", ...]

    def __init__(self, *parts: "Node") -> None:
        object.__setattr__(self, "parts", tuple(parts))


@dataclass(frozen=True, init=False)
class Or:
    """Any part matches. ``Or()`` matches nothing."""

    parts: Tuple["Node", ...]

    def __init__(self, *parts: "Node") -> None:
        object.__setattr__(self, "parts", tuple(parts))


@dataclass(frozen=True)
class Not:
    """The part does not match."""

    part: "Node"


Node = Union[Term, Phrase, Range, Contains, Exists, Period, Shape, And, Or, Not]


@dataclass(frozen=True)
class SortKey:
    """Sort by ``field``."""

    field: str
    descending: bool = False

    def __post_init__(self) -> None:
        check_field(self.field)


@dataclass(frozen=True)
class SearchRequest:
    """One question to the search index.

    Parameters
    ----------
    filters:
        Documents must match all of them.
    fields:
        The fields to return, empty: only the backend's id field.
    facets:
        Fields whose values (with counts) are to be counted.
    rows:
        Number of documents to return; ``0`` only counts.
    start:
        Offset into the result, not combined with ``cursor``.
    sort:
        Sort order. Cursor paging needs a sort that ends in a unique field.
    cursor:
        ``None``: no cursor paging. ``FIRST_PAGE`` or the ``next_cursor`` of
        the previous response: cursor paging.
    versions:
        Search all versions of the datasets instead of only the latest ones.
    """

    filters: Tuple[Node, ...] = ()
    fields: Tuple[str, ...] = ()
    facets: Tuple[str, ...] = ()
    rows: int = 10
    start: int = 0
    sort: Tuple[SortKey, ...] = ()
    cursor: Optional[str] = None
    versions: bool = False

    def __post_init__(self) -> None:
        for name in (*self.fields, *self.facets):
            check_field(name)


@dataclass(frozen=True)
class SearchResponse:
    """The answer to a ``SearchRequest``.

    ``status`` is HTTP like: a non 2xx status means the backend rejected the
    request and the response is empty. A backend that can't be reached
    raises ``BackendUnavailable`` instead.
    """

    status: int = 200
    total: int = 0
    docs: List[Dict[str, Any]] = field(default_factory=list)
    facets: Dict[str, List[Tuple[str, int]]] = field(default_factory=dict)
    next_cursor: Optional[str] = None

    @property
    def ok(self) -> bool:
        """The backend accepted the request."""
        return 200 <= self.status < 300

    def flat_facets(self) -> Dict[str, List[Union[str, int]]]:
        """Facet counts as ``{field: [value, count, value, count, ...]}``.

        The shape the API has always returned.
        """
        return {
            name: [item for pair in pairs for item in pair]
            for name, pairs in self.facets.items()
        }


def any_of(field_name: str, values: Tuple[str, ...]) -> Node:
    """``Term`` match of any of ``values``."""
    terms = tuple(Term(field_name, v) for v in values)
    return terms[0] if len(terms) == 1 else Or(*terms)


def walk(node: Node) -> Tuple[Node, ...]:
    """All nodes of the tree, ``node`` first."""
    if isinstance(node, (And, Or)):
        return (node, *(n for part in node.parts for n in walk(part)))
    if isinstance(node, Not):
        return (node, *walk(node.part))
    return (node,)


def fields_of(node: Node) -> frozenset[str]:
    """The fields a filter looks at."""
    return frozenset(n.field for n in walk(node) if not isinstance(n, (And, Or, Not)))


def parse_envelope(value: Any) -> Optional[Tuple[float, float, float, float]]:
    """``ENVELOPE(min_lon, max_lon, max_lat, min_lat)`` -> the four floats.

    Multi valued fields come as a list, the first entry is used.
    """
    if isinstance(value, list):
        value = value[0] if value else None
    if not isinstance(value, str):
        return None
    inner = value.strip()
    if not inner.upper().startswith("ENVELOPE(") or not inner.endswith(")"):
        return None
    try:
        min_lon, max_lon, max_lat, min_lat = (
            float(v) for v in inner[len("ENVELOPE(") : -1].split(",")
        )
    except ValueError:
        return None
    return min_lon, max_lon, max_lat, min_lat


def parse_interval(value: Any) -> Optional[Tuple[str, str]]:
    """``[<start> TO <end>]`` -> ``(start, end)``, ``*`` for open ends."""
    if isinstance(value, list):
        value = value[0] if value else None
    if not isinstance(value, str):
        return None
    inner = value.strip()
    if not (inner.startswith("[") and inner.endswith("]")):
        return (inner, inner) if inner else None
    start, sep, end = inner[1:-1].partition(" TO ")
    if not sep:
        return None
    return start.strip(), end.strip()
