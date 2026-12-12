"""The interface every search backend implements, and the backend registry.

A backend is bound to one pair of collections (``Collections``: all versions
and latest versions) when it is made. Its methods take no collection or
project argument, so code that holds a backend can't reach another project's
index.
"""

from __future__ import annotations

from typing import (
    AsyncIterator,
    Callable,
    Dict,
    List,
    Mapping,
    Protocol,
    Sequence,
    Tuple,
)

from ..projects.names import Collections
from .query import Node, SearchRequest, SearchResponse


class BackendUnavailable(RuntimeError):
    """The search backend could not be reached."""


class UnknownBackend(ValueError):
    """No search backend of that name."""


class SearchBackend(Protocol):
    """What the API needs from a search index."""

    @property
    def cache_key(self) -> str:
        """Identifies the index this backend reads, for result caches."""
        ...

    def list_fields(self) -> List[str]:
        """The searchable facet fields of the index.

        Synchronous: it is read once when the server configuration is made,
        outside of any event loop. An unreachable backend gives ``[]``.
        """
        ...

    async def search(self, request: SearchRequest) -> SearchResponse:
        """Answer one request."""
        ...

    def iter_docs(self, request: SearchRequest) -> AsyncIterator[Dict[str, object]]:
        """All matching documents, paged by ``request.rows``.

        The request's ``cursor`` and ``start`` are ignored.
        """
        ...

    async def add(self, docs: Sequence[Mapping[str, object]]) -> int:
        """Add documents to the latest versions, return how many were added.

        The documents are searchable when the call returns. Duplicates are
        not checked, that is the caller's job.
        """
        ...

    async def delete(self, filters: Tuple[Node, ...]) -> None:
        """Delete the latest version documents matching all ``filters``."""
        ...


BackendFactory = Callable[[str, Collections], SearchBackend]
"""Makes a backend from the backend url and the collections."""

_BACKENDS: Dict[str, BackendFactory] = {}


def register_backend(name: str, factory: BackendFactory) -> None:
    """Make a backend selectable by ``name`` in the configuration."""
    _BACKENDS[name] = factory


def backend_names() -> List[str]:
    """The names of all registered backends."""
    return sorted(_BACKENDS)


def make_backend(name: str, url: str, collections: Collections) -> SearchBackend:
    """Make the backend ``name`` for ``collections`` at ``url``."""
    try:
        factory = _BACKENDS[name]
    except KeyError:
        raise UnknownBackend(
            f"Unknown search backend {name!r}, "
            f"choose from: {', '.join(backend_names())}"
        ) from None
    return factory(url, collections)
