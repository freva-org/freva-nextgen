"""Backend neutral search.

The API builds ``SearchRequest`` objects from the neutral query model in
``query`` and hands them to a ``SearchBackend``. Which backend serves a
deployment is configuration (``API_SEARCH_BACKEND``, ``[search] backend``),
the code that builds the queries does not change.

Backends: ``solr`` (default) and ``memory`` (tests). A new backend
implements ``SearchBackend`` and calls ``register_backend``.
"""

from . import memory, solr  # noqa: F401  (register the backends)
from .backend import (
    BackendUnavailable,
    SearchBackend,
    UnknownBackend,
    backend_names,
    make_backend,
    register_backend,
)
from .query import (
    FIRST_PAGE,
    SEQ,
    And,
    Contains,
    Exists,
    InvalidField,
    Node,
    Not,
    Or,
    Period,
    Phrase,
    Range,
    Relation,
    SearchRequest,
    SearchResponse,
    Shape,
    SortKey,
    Term,
    any_of,
)

__all__ = [
    "FIRST_PAGE",
    "SEQ",
    "And",
    "BackendUnavailable",
    "Contains",
    "Exists",
    "InvalidField",
    "Node",
    "Not",
    "Or",
    "Period",
    "Phrase",
    "Range",
    "Relation",
    "SearchBackend",
    "SearchRequest",
    "SearchResponse",
    "Shape",
    "SortKey",
    "Term",
    "UnknownBackend",
    "any_of",
    "backend_names",
    "make_backend",
    "register_backend",
]
