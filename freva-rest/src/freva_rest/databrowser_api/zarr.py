"""Publish search results to the zarr streaming service.

Kept apart from the search: the search finds documents, this module turns
their locations into zarr urls.
"""

from typing import Any, AsyncIterator, Dict, List, Literal, Sized, Tuple

from freva_rest.freva_data_portal.utils import publish_datasets
from freva_rest.logger import logger

from .core import DatabrowserSearch

PUBLISH_ERROR = "Internal error, service not able to publish"


async def publish(uri: str, **zarr_options: Any) -> str:
    """Publish ``uri`` for zarr streaming, return the zarr url.

    Returns an error message instead of raising: one dataset that can't be
    published must not break a whole result stream.
    """
    zarr_options.setdefault("username", "")
    try:
        return await publish_datasets(uri, **zarr_options)
    except Exception as pub_err:
        logger.error("Failed to publish to Redis for %s: %s", uri, pub_err)
        return PUBLISH_ERROR


async def zarr_response(
    search: DatabrowserSearch,
    catalogue_type: Literal["intake", None],
    num_results: int,
    **zarr_options: Any,
) -> AsyncIterator[str]:
    """Stream the zarr urls of a search, plain or as an intake catalogue.

    Parameters
    ----------
    search: DatabrowserSearch
        The search whose results are published.
    catalogue_type: str
        What type of catalogue should be considered, None for no catalouge
    num_results: int
        Number of found objects
    """
    uniq_key = search.uniq_key
    fields: Tuple[str, ...] = search.uniq_keys
    if catalogue_type == "intake":
        fields = search.catalogue_fields()
        _, intake = await search.init_intake_catalogue()
        async for string in search.intake_catalogue(intake.catalogue, True):
            yield string
        yield ',\n   "catalog_dict": ['

    num = 1
    async for result in search.iter_results(*fields):
        prefix = suffix = ""
        zarr_path = await publish(result[uniq_key], **zarr_options)

        if catalogue_type == "intake":
            if zarr_path == PUBLISH_ERROR:  # pragma: no cover
                error_entry: Dict[str, List[Sized]] = {
                    uniq_key: ["Internal error, service not available"],
                    "format": ["zarr"],
                }
                output = search.catalogue_entry(error_entry)
            else:
                result[uniq_key] = zarr_path
                output = search.catalogue_entry(result)
            prefix = "   "
            suffix = "," if num < num_results else ""
        else:
            output = zarr_path

        num += 1
        yield f"{prefix}{output}{suffix}\n"

    if catalogue_type == "intake":
        yield "\n   ]\n}"


async def publish_docs(
    docs: List[Dict[str, Any]], uniq_key: str, **zarr_options: Any
) -> None:
    """Replace the location of each document by its zarr url, in place."""
    for doc in docs:
        doc[uniq_key] = await publish(doc[uniq_key], **zarr_options)
        doc["fs_type"] = doc.get("fs_type", "posix")
