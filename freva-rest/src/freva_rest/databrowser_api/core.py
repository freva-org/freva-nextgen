"""The databrowser search: freva query parameters -> search backend requests."""

import hashlib
import json
from datetime import datetime
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncIterator,
    Dict,
    List,
    Literal,
    Optional,
    Self,
    Sequence,
    Sized,
    Tuple,
    Union,
)

from dateutil.parser import ParserError, parse
from fastapi import HTTPException
from pymongo import UpdateOne, errors

from freva_rest import __version__
from freva_rest.exceptions import ValidationError
from freva_rest.logger import logger
from freva_rest.search import (
    Exists,
    Node,
    Not,
    Or,
    Period,
    Phrase,
    Relation,
    SearchRequest,
    SearchResponse,
    Shape,
    SortKey,
    Term,
    any_of,
)
from freva_rest.utils.stats_utils import store_api_statistics

from ..config import AsyncTTLCache
from .schema import (
    FlavourResponse,
    FlavourType,
    IntakeCatalogue,
    IntakeType,
    SearchFlavours,
    SearchResult,
)
from .services import Flavour, Translator

if TYPE_CHECKING:  # pragma: no cover
    from freva_rest.context import ProjectContext

BUILTIN_FLAVOURS = ["freva", "cmip6", "cmip5", "cordex", "user"]

SELECT_METHODS: Dict[str, Relation] = {
    "strict": "within",
    "flexible": "intersects",
    "file": "contains",
}
"""The ``time_select`` and ``bbox_select`` methods of the API."""

DEFAULT_SORT: Tuple[SortKey, ...] = (SortKey("file", descending=True),)


def time_filter(time: str, time_select: str = "flexible") -> Tuple[Node, ...]:
    """The filter of the ``time`` search parameter.

    Parameters
    ----------
    time: str, default: ""
        Special search facet to refine/subset search results by time.
        This can be a string representation of a time range or a single
        time step. The time steps have to follow ISO-8601. Valid strings are
        ``%Y-%m-%dT%H:%M`` to ``%Y-%m-%dT%H:%M`` for time ranges and
        ``%Y-%m-%dT%H:%M``. **Note**: You don't have to give the full string
        format to subset time steps ``%Y``, ``%Y-%m`` etc are also valid.
    time_select: str, default: flexible
        Operator that specifies how the time period is selected. Choose from
        flexible (default), strict or file. ``strict`` returns only those files
        that have the *entire* time period covered. The time search ``2000 to
        2012`` will not select files containing data from 2010 to 2020 with
        the ``strict`` method. ``flexible`` will select those files as
        ``flexible`` returns those files that have either start or end period
        covered. ``file`` will only return files where the entire time
        period is contained within *one single* file.

    Raises
    ------
    ValidationError: If parsing the dates failed or if time_select is invalid.
    """
    if not time:
        return ()
    time = "".join(time.split())
    try:
        relation = SELECT_METHODS[time_select]
    except KeyError as exc:
        methods = ", ".join(SELECT_METHODS.keys())
        raise ValidationError(f"Choose `time_select` from {methods}") from exc
    start, _, end = time.lower().partition("to")
    try:
        start = parse(start or "1", default=datetime(1, 1, 1, 0, 0, 0)).isoformat()
        end = parse(
            end or "9999", default=datetime(9999, 12, 31, 23, 59, 59)
        ).isoformat()
    except ParserError as exc:
        raise ValidationError(exc) from exc
    return (Period(start, end, relation),)


def bbox_filter(bbox: str, bbox_select: str = "flexible") -> Tuple[Node, ...]:
    """The filter of the ``bbox`` search parameter.

    Parameters
    ----------
    bbox: str, default: ""
        Special search facet to refine/subset search results by spatial extent.
        Valid strings are ``min_lon,max_lon,min_lat,max_lat``. **Note**:
        Longitude values must be between -180 and 180, latitude values between
        -90 and 90.
    bbox_select: str, default: flexible
        Operator that specifies how the spatial extent is selected. Choose from
        flexible (default), strict or file. ``strict`` returns only those files
        that fully contain the query extent. The bbox search ``-10,10,-10,10``
        will not select files covering only ``0,5,0,5`` with the ``strict``
        method. ``flexible`` will select those files as it returns files that
        have any overlap with the query extent. ``file`` will only return files
        where the entire spatial extent is contained by the query geometry.

    Raises
    ------
    ValidationError: If parsing the coordinates failed, if bbox_select is invalid
                    or if the coordinates are out of bounds.
    """
    if not bbox:
        return ()
    bbox = "".join(part.strip() for part in bbox.split())
    try:
        relation = SELECT_METHODS[bbox_select.lower()]
    except KeyError as exc:
        methods = ", ".join(SELECT_METHODS.keys())
        raise ValidationError(f"Choose `bbox_select` from {methods}") from exc
    try:
        min_lon, max_lon, min_lat, max_lat = (float(v) for v in bbox.split(","))
    except ValueError as exc:
        raise ValidationError(f"Failed to parse bbox string: {exc}") from exc
    if not (-180 <= min_lon <= 180 and -180 <= max_lon <= 180):
        raise ValidationError("Longitude must be between -180 and 180")
    if not (-90 <= min_lat <= 90 and -90 <= max_lat <= 90):
        raise ValidationError("Latitude must be between -90 and 90")
    return (Shape(min_lon, max_lon, min_lat, max_lat, relation),)


def split_values(
    key: str, values: Sequence[str], case_sensitive: bool
) -> Tuple[Tuple[str, ...], Tuple[str, ...]]:
    """Split the values of one search key into wanted and unwanted values.

    ``not x``, ``!x``, ``-x`` and every value of a ``<key>_not_`` key are
    unwanted.
    """
    positive: List[str] = []
    negative: List[str] = []
    for value in values:
        if not value:
            continue
        if not case_sensitive:
            value = value.lower()
        if value.lower().startswith("not "):
            negative.append(value[4:])
        elif value[0] in ("!", "-"):
            negative.append(value[1:])
        elif "_not_" in key:
            negative.append(value)
        else:
            positive.append(value)
    return tuple(p for p in positive if p), tuple(n for n in negative if n)


def facet_filters(
    facets: Dict[str, List[str]], uniq_keys: Sequence[str]
) -> Tuple[Node, ...]:
    """The filters of the facet search parameters."""
    filters: List[Node] = []
    for key, values in facets.items():
        if key == "zarr_stream":
            continue
        positive, negative = split_values(key, values, key in uniq_keys)
        name = key.lower().replace("_not_", "")
        if positive:
            filters.append(any_of(name, positive))
        if negative:
            filters.append(Not(any_of(name, negative)))
    return tuple(filters)


def user_filter(flavour: str) -> Node:
    """Only user data for the ``user`` flavour, no user data otherwise."""
    if flavour == "user":
        return Exists("user")
    return Not(Exists("user"))


def request_key(cache_key: str, uniq_key: str, request: SearchRequest) -> str:
    """A stable cache key of a search request against one index."""
    raw = f"{cache_key}|{uniq_key}|{request!r}"
    return hashlib.sha256(raw.encode()).hexdigest()


class DatabrowserSearch:
    """Translate databrowser searches into search backend requests, and
    ingest user data.

    Parameters
    ----------
    config: ProjectContext
        An instance of the server configuration class.
    uniq_key: str, default: file
        The type of search result, which can be either "file" or "uri". This
        parameter determines whether the search will be based on file paths or
        Uniform Resource Identifiers (URIs).
    flavour: str, default: freva
        The Data Reference Syntax (DRS) standard specifying the type of climate
        datasets to query. The available DRS standards can be retrieved using the
        ``GET /overview`` method.
    start: int, default: 0
        Specify the starting point for receiving results.
    multi_version: bool, default: False
        Use versioned datasets in stead of latest versions.
    translate: bool, default: True
        Translate the output to the required DRS flavour.
    """

    uniq_keys: Tuple[str, str] = ("file", "uri")
    """The names of all unique keys in the indexing system."""

    always_return_fields: Tuple[str, ...] = ("fs_type",)
    """Fields that are always part of a search result, on top of whatever
    was requested."""

    extra_return_fields: Tuple[str, ...] = ("time", "bbox", "file", "uri")
    """Returnable fields, but missing from the project's facet fields."""

    max_return_fields: int = 25
    """Upper bound for the number of fields a client may request at once."""

    batch_size: int = 150
    """Page size when iterating over search results."""

    def __init__(
        self,
        config: "ProjectContext",
        *,
        uniq_key: Literal["file", "uri"] = "file",
        flavour: Union[FlavourType, str] = "freva",
        start: int = 0,
        multi_version: bool = True,
        translate: bool = True,
        _translator: Union[None, Translator] = None,
        **query: list[str],
    ) -> None:
        self._config = config
        self.backend = config.search()
        self.uniq_key = uniq_key
        self.start = start
        self.multi_version = multi_version
        self.translator = _translator or Translator(flavour, translate, config=config)
        time = time_filter(
            query.pop("time", [""])[0],
            query.pop("time_select", ["flexible"])[0],
        )
        bbox = bbox_filter(
            query.pop("bbox", [""])[0],
            query.pop("bbox_select", ["flexible"])[0],
        )
        self.facets = self.translator.translate_query(query, backwards=True)
        self.filters: Tuple[Node, ...] = (
            *time,
            *bbox,
            user_filter(self.translator.flavour),
            *facet_filters(self.facets, self.uniq_keys),
        )
        self.fwrites: Dict[str, str] = {}
        self.total_ingested_files = 0
        self.total_duplicated_files = 0

        # TODO: If one adds a dataset from cloud storage, the file system type
        # should be changed to cloud storage type. We need to find an approach
        # to determine the file system
        self.fs_type: str = "posix"
        self._cache: AsyncTTLCache[SearchResponse] = AsyncTTLCache()

    def _request(self, **kwargs: Any) -> SearchRequest:
        """A request with this search's filters, sort and collection."""
        kwargs.setdefault("filters", self.filters)
        kwargs.setdefault("sort", DEFAULT_SORT)
        kwargs.setdefault("versions", self.multi_version)
        return SearchRequest(**kwargs)

    async def _iter_docs(self, *fields: str) -> AsyncIterator[Dict[str, Any]]:
        """All matching documents with ``fields``, from ``self.start`` on."""
        skip = self.start
        request = self._request(fields=fields, rows=self.batch_size)
        async for doc in self.backend.iter_docs(request):
            if skip > 0:
                skip -= 1
                continue
            yield doc

    async def overview_process(
        self, all_flavour_responses: List[FlavourResponse], user_name: str
    ) -> SearchFlavours:
        flavours = []
        attributes = {}
        translator = Translator("freva")
        for flavour_response in all_flavour_responses:
            flavour_name = flavour_response.flavour_name
            flavours.append(flavour_name)
            if flavour_name in ("cordex",):
                attributes[flavour_name] = list(flavour_response.mapping.values())
            else:
                attributes[flavour_name] = [
                    v
                    for v in flavour_response.mapping.values()
                    if v not in translator.cordex_keys
                ]
        return SearchFlavours(flavours=flavours, attributes=attributes)

    @staticmethod
    def _validate_query_params(
        query: Dict[str, Any],
        valid_facets: list[str],
        uniq_keys: Tuple[str, str] = ("file", "uri"),
    ) -> None:
        """Validate query parameters against valid facets."""
        allowed_params = ("time_select", "bbox_select", "zarr_stream") + uniq_keys

        for key in query:
            clean_key = key.lower().replace("_not_", "")
            if clean_key not in valid_facets and clean_key not in allowed_params:
                raise HTTPException(status_code=422, detail="Could not validate input.")

    @classmethod
    async def validate_parameters(
        cls,
        config: "ProjectContext",
        *,
        uniq_key: Literal["file", "uri"] = "file",
        flavour: Union[FlavourType, str] = "freva",
        start: int = 0,
        multi_version: bool = False,
        translate: bool = True,
        user_name: Optional[str] = None,
        **query: list[str],
    ) -> Self:
        """Create a search with parameter validation.

        Parameters
        ----------
        config: ProjectContext
            An instance of the server configuration class.
        uniq_key: str, default: file
            The type of search result, which can be either "file" or "uri".
        flavour: str, default: freva
            The Data Reference Syntax (DRS) standard of the query.
        start: int, default: 0
            Specify the starting point for receiving results.
        multi_version: bool, default: False
            Use versioned datasets in stead of latest versions.
        translate: bool, default: True
            Translate the output to the required DRS flavour.
        user_name: Optinonal[str], default: None
            The current user name for flavour validation.
        """
        translator = await Flavour.validate_and_get_flavour(config, flavour, user_name)
        translator.translate = translate
        valid_facets = translator.valid_facets
        version_param = translator.translate_facets(["version"])[0]

        if not multi_version and version_param in query:
            raise HTTPException(status_code=422, detail="Could not validate input.")
        cls._validate_query_params(query, valid_facets, cls.uniq_keys)

        return cls(
            config,
            flavour=flavour,
            translate=translate,
            uniq_key=uniq_key,
            start=start,
            multi_version=multi_version,
            _translator=translator,
            **query,
        )

    @classmethod
    async def refresh_extended_search_cache(
        cls,
        config: "ProjectContext",
        uniq_key: Literal["file", "uri"] = "file",
        max_results: int = 100,
    ) -> None:
        """Fill the cache of the unfiltered extended search of a project."""
        this = cls(
            config,
            flavour="freva",
            translate=True,
            start=0,
            uniq_key=uniq_key,
            multi_version=False,
        )
        _ = await this.extended_search(
            [],
            max_results=max_results,
            use_cache=False,
            set_cache=True,
        )

    async def _create_intake_catalogue(self, *facets: str) -> IntakeType:
        var_name = self.translator.forward_lookup["variable"]
        catalogue: IntakeType = {
            "esmcat_version": "0.1.0",
            "attributes": [
                {
                    "column_name": v,
                    "vocabulary": "",
                }
                for v in facets
            ],
            "assets": {
                "column_name": self.uniq_key,
                "format_column_name": "format",
            },
            "id": "freva",
            "description": f"Catalogue from freva-databrowser v{__version__}",
            "title": "freva-databrowser catalogue",
            "last_updated": f"{datetime.now().isoformat()}",
            "aggregation_control": {
                "variable_column_name": var_name,
                # An empty list is not "do not group": intake-esm reads it as
                # "group by every column"
                "groupby_attrs": [f for f in facets if f != var_name],
                "aggregations": [
                    {
                        "type": "union",
                        "attribute_name": f,
                        "options": {},
                    }
                    for f in facets
                ],
            },
        }
        return catalogue

    async def init_intake_catalogue(self) -> Tuple[int, IntakeCatalogue]:
        """Create an intake catalogue from the search."""
        fields = self._config.solr_fields
        response = await self.backend.search(
            self._request(facets=tuple(fields), rows=0)
        )
        facets = [
            self.translator.forward_lookup.get(v, v)
            for v in self.translator.facet_hierarchy
            if response.facets.get(v)
        ]
        catalogue = await self._create_intake_catalogue(*facets)
        return response.status, IntakeCatalogue(
            catalogue=catalogue, total_count=response.total
        )

    async def _delete_from_mongo(self, search_keys: Dict[str, Union[str, int]]) -> None:
        """
        Delete bulk user metadata from MongoDB based on the search keys.

        Parameters
        ----------
        search_keys: Dict[str, str]
            A dictionariy containing search keys used to identify
            data for deletion.
        """
        try:
            query = {
                key: value if key.lower() == "file" else str(value).lower()
                for key, value in search_keys.items()
            }
            await self._config.mongo_collection_userdata.delete_many(query)
            logger.info("[MONGO] Deleted metadata with query: %s", query)
        except Exception as error:
            logger.warning("[MONGO] Could not remove metadata: %s", error)

    async def _insert_to_mongo(self, metadata_batch: List[Dict[str, Any]]) -> None:
        """
        Bulk upsert user metadata into MongoDB.

        Parameters
        ----------
        metadata_batch: List[Dict[str, Any]]
            A list of dictionaries containing metadata to insert into MongoDB.
        """
        bulk_operations = []

        for metadata in metadata_batch:
            filter_query = {"file": metadata["file"], "uri": metadata["uri"]}
            update_query = {"$set": metadata}

            bulk_operations.append(UpdateOne(filter_query, update_query, upsert=True))
        if bulk_operations:
            try:
                result = await self._config.mongo_collection_userdata.bulk_write(
                    bulk_operations,
                    ordered=False,
                    bypass_document_validation=False,
                )
                successful_upsert = (
                    result.upserted_count
                    + result.modified_count
                    + result.inserted_count
                )
                logger.info(
                    "[MONGO] Successfully inserted or updated "
                    "%s records into MongoDB."
                    "%s records already up-to-date.",
                    successful_upsert,
                    result.matched_count,
                )

            except errors.BulkWriteError as bwe:
                for err in bwe.details["writeErrors"]:
                    error_index = err["index"]
                    logger.error(
                        "[MONGO] Error in document at index %s: %s",
                        error_index,
                        err["errmsg"],
                    )
                    logger.error(
                        "[MONGO] Problematic document: %s",
                        metadata_batch[error_index],
                    )
                    successful_writes = (
                        bwe.details.get("nInserted", 0)
                        + bwe.details.get("nUpserted", 0)
                        + bwe.details.get("nModified", 0)
                    )
                    nMatched = bwe.details.get("nMatched", 0)
                logger.info(
                    "[MONGO] Partially succeeded: %s "
                    "documents inserted/updated successfully."
                    "%s documents already up-to-date.",
                    successful_writes,
                    nMatched,
                )
            except Exception as error:
                logger.exception("[MONGO] Could not insert metadata: %s", error)

    async def store_results(
        self, num_results: int, status: int, endpoint: str = "databrowser"
    ) -> None:
        """Store the query into a database.

        Parameters
        ----------
        num_results: int
            The number of files that has been found.
        status: int
            The HTTP request status
        endpoint: str
            The endpoint name for tracking
        """
        facets = {k: "&".join(v) for (k, v) in self.facets.items()}

        await store_api_statistics(
            config=self._config,
            num_results=num_results,
            status=status,
            api_type="databrowser",
            endpoint=endpoint,
            query_params=facets,
            flavour=self.translator.flavour,
            uniq_key=self.uniq_key,
        )

    def _process_catalogue_result(self, out: Dict[str, List[Sized]]) -> Dict[str, Any]:
        result = {}
        var_name = self.translator.forward_lookup["variable"]
        for freva_key in [self.uniq_key] + self.translator.facet_hierarchy:
            if out.get(freva_key):
                translated_key = self.translator.forward_lookup.get(
                    freva_key, freva_key
                )
                value = out[freva_key]
                result[translated_key] = (
                    list(value)
                    if translated_key == var_name
                    else (value[0] if isinstance(value, list) and value else value)
                )
        return result

    def catalogue_fields(self) -> Tuple[str, ...]:
        """The fields of an intake catalogue entry."""
        return (self.uniq_key, *self._config.solr_fields)

    async def _iterintake(self) -> AsyncIterator[str]:
        encoder = json.JSONEncoder(indent=3)
        init = True
        yield ',\n   "catalog_dict": '
        async for result in self._iter_docs(*self.catalogue_fields()):
            entry = self._process_catalogue_result(result)
            sep = "[" if init else ","
            yield f"{sep}\n   "
            init = False
            for line in list(encoder.iterencode(entry)):
                yield line

    async def intake_catalogue(
        self, catalogue: IntakeType, header_only: bool = False
    ) -> AsyncIterator[str]:
        """Create an intake catalogue from the search."""
        encoder = json.JSONEncoder(indent=3)
        for line in list(encoder.iterencode(catalogue))[:-1]:
            yield line
        if header_only is False:
            async for line in self._iterintake():
                yield line
            yield "\n   ]\n}"

    def _build_field_list(self, fields: Optional[List[str]]) -> List[str]:
        """Translate, validate and assemble the fields to return.

        Parameters
        ----------
        fields: list[str], default: None
            The additional fields requested by the client.

        Returns
        -------
        list[str]: the validated field names, unique key first.
        """
        requested = self.translator.translate_facets(
            [f for f in fields or [] if f], backwards=True
        )
        if len(requested) > self.max_return_fields:
            raise HTTPException(
                status_code=422,
                detail=(
                    "Too many fields requested, at most "
                    f"{self.max_return_fields} fields can be returned."
                ),
            )
        allowed = set(self._config.solr_fields) | set(self.extra_return_fields)
        invalid = sorted({f for f in requested if f not in allowed})
        if invalid:
            raise HTTPException(
                status_code=422,
                detail=(
                    f"Invalid fields: {', '.join(invalid)}. Valid fields are: "
                    f"{', '.join(sorted(allowed))}."
                ),
            )
        # dict.fromkeys de-duplicates while keeping the order, the mandatory
        # fields are prepended so that they always survive de-duplication.
        return list(
            dict.fromkeys([self.uniq_key, *self.always_return_fields, *requested])
        )

    def _translate_docs(self, docs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Translate the field names of the search results to the flavour.
        The unique key is never translated, clients look it up by the very name
        they asked the search results for.
        """
        if not self.translator.translate:
            return docs
        lookup = self.translator.forward_lookup
        # every reserved key is protected, not just the unique key
        reserved = (self.uniq_key, *self.always_return_fields)
        translated: List[Dict[str, Any]] = []
        for doc in docs:
            new: Dict[str, Any] = {}
            for key in reserved:
                if key in doc:
                    new[key] = doc[key]
            for key, value in doc.items():
                if key in new:
                    continue
                name = lookup.get(key, key)
                if name in new:
                    name = key
                if name in new:  # pragma: no cover
                    continue
                new[name] = value
            translated.append(new)
        return translated

    async def extended_search(
        self,
        facets: Optional[List[str]],
        max_results: int,
        fields: Optional[List[str]] = None,
        use_cache: bool = True,
        set_cache: bool = True,
    ) -> Tuple[int, SearchResult]:
        """Search with facet counts, for the databrowser web ui.

        Returns
        -------
        int: status code of the search backend.
        """
        facets = [f for f in facets or [] if f not in ("*", "all")] or [
            f for f in self._config.solr_fields
        ]
        if self.multi_version and "version" not in facets:
            facets.append("version")
        search_facets = self.translator.translate_facets(facets, backwards=True)
        request = self._request(
            fields=tuple(self._build_field_list(fields)),
            facets=tuple(search_facets),
            rows=max_results,
            start=self.start,
        )
        key = request_key(self.backend.cache_key, self.uniq_key, request)

        cached: Optional[SearchResponse] = None
        if use_cache:
            cached = await self._cache.get(key)
        if cached is not None and cached.ok:
            response = cached
        else:
            response = await self.backend.search(request)
            if set_cache and response.ok:
                await self._cache.set(key, response)

        return (
            response.status,
            SearchResult(
                total_count=response.total,
                facets=self.translator.translate_query(response.flat_facets()),
                search_results=self._translate_docs(response.docs),
                facet_mapping={
                    k: self.translator.forward_lookup[k]
                    for k in search_facets
                    if k in self.translator.forward_lookup
                },
                primary_facets=self.translator.primary_keys,
            ),
        )

    async def init_stream(self) -> Tuple[int, int]:
        """Count the search results.

        Returns
        -------
        int: status code of the search backend, int: number of results
        """
        response = await self.backend.search(self._request(rows=0))
        return response.status, response.total

    async def stream_response(self) -> AsyncIterator[str]:
        """Search for uniq keys matching given search facets.

        Returns
        -------
        AsyncIterator: Stream of search results.
        """
        async for result in self._iter_docs(*self.uniq_keys):
            yield f"{result[self.uniq_key]}\n"

    async def iter_results(self, *fields: str) -> AsyncIterator[Dict[str, Any]]:
        """All matching documents with ``fields`` (default: the uniq keys)."""
        async for doc in self._iter_docs(*(fields or self.uniq_keys)):
            yield doc

    async def _is_duplicate(self, uri: str, file_path: str) -> bool:
        """Whether a document with ``uri`` or ``file_path`` is indexed."""
        response = await self.backend.search(
            SearchRequest(
                filters=(Or(Phrase("uri", uri), Phrase("file", file_path)),),
                rows=0,
            )
        )
        return response.total > 0

    async def _ingest_user_metadata(self, user_metadata: List[Dict[str, Any]]) -> None:
        """
        Ingest validated user metadata.

        Parameters
        ----------
        user_metadata: List[Dict[str, Any]]
            A list of validated user metadata dictionaries.
        """
        processed_metadata = [
            {**metadata, **self.fwrites} for metadata in user_metadata
        ]
        for i in range(0, len(processed_metadata), self.batch_size):
            batch = processed_metadata[i : i + self.batch_size]
            processed_batch = await self._process_metadata(batch)
            self.total_duplicated_files += len(batch) - len(processed_batch)
            if processed_batch:
                self.total_ingested_files += await self.backend.add(processed_batch)
                await self._insert_to_mongo(processed_batch)

    async def _process_metadata(
        self,
        metadata_batch: List[Dict[str, Union[str, List[str], Dict[str, str]]]],
    ) -> List[Dict[str, Union[str, List[str], Dict[str, str]]]]:
        """Process the metadata batch by removing duplicates before ingestion."""
        new_entries = []
        for metadata in metadata_batch:
            uri = metadata.get("uri", "")
            file_path = metadata.get("file", "")

            if not uri and not file_path:
                continue
            if not await self._is_duplicate(str(uri), str(file_path)):
                new_entries.append(metadata)
        return [dict(t) for t in {tuple(sorted(d.items())) for d in new_entries}]

    async def _purge_user_data(self, search_keys: Dict[str, Union[str, int]]) -> None:
        """
        Purge the user data from the search index and MongoDB.

        Parameters
        ----------
        search_keys: Dict[str, str]
            The search keys used to identify the data to be purged.
        """
        filters = tuple(
            Term(
                key.lower(),
                str(value) if key.lower() == "file" else str(value).lower(),
            )
            for key, value in search_keys.items()
        )
        await self.backend.delete(filters)
        await self._delete_from_mongo(search_keys)

    async def _validate_user_metadata(
        self,
        user_metadata: Sequence[Dict[str, str]],
    ) -> List[Dict[str, str]]:
        """
        Validate the user metadata by checking for required fields.

        parameters:
        ----------
        user_metadata: Sequence[Dict[str, str]]
            A sequence of user metadata entries, which can be
            dictionaries containing metadata.

        Returns:
        --------
            List[Dict[str, str]]: A list of validated metadata
            dictionaries ready for ingestion.

        Raises:
        -------
            HTTPException: If no valid metadata is found
            or if required fields are missing.
        """
        required_fields = {"file", "variable", "time", "time_frequency"}
        validated_user_metadata: List[Dict[str, str]] = []
        for metadata in user_metadata:
            if not required_fields.issubset(metadata):
                logger.warning(
                    f"Invalid metadata: missing one or"
                    f"more required fields {required_fields}"
                )
                continue
            metadata["uri"] = metadata["file"]
            validated_user_metadata.append(metadata)
        if not validated_user_metadata:
            raise HTTPException(
                status_code=422, detail="No valid metadata found in the input."
            )
        return validated_user_metadata

    async def add_user_metadata(
        self,
        user_name: str,
        user_metadata: List[Dict[str, Any]],
        **fwrites: Dict[str, str],
    ) -> str:
        """
        Add validated user metadata to the search index
        and MongoDB.

        parameters:
        ----------
        user_name: str
            The username associated with the metadata.
        user_metadata: List[Dict[str, Any]]
            The metadata to be ingested.
        fwrites: Dict[str, str]
            Optional additional metadata to be added to the user metadata.
        """
        self.fwrites |= {
            "user": user_name,
            "fs_type": self.fs_type,
        } | fwrites.get("facets", {})
        await self._ingest_user_metadata(user_metadata)

        logger.info(
            "Ingested %d files into the search index and MongoDB",
            self.total_ingested_files,
        )
        if self.total_ingested_files == 0:
            status_msg = (
                f"No data was added to the databrowser. "
                f"{self.total_duplicated_files} files were "
                f"duplicates and not added."
            )
        else:
            status_msg = (
                f"{self.total_ingested_files} have been successfully "
                f"added to the databrowser. {self.total_duplicated_files} "
                f"files were duplicates and not added."
            )
        return status_msg

    async def delete_user_metadata(
        self, user_name: str, search_keys: Dict[str, Union[str, int]]
    ) -> None:
        """
        Delete user data from the search index and MongoDB.

        This method deletes the data associated with a user from both the
        search index and MongoDB, using specific search keys to find and then
        purge the data.

        Parameters:
        ----------
        user: str
            The identifier of the user whose data is being deleted.
        search_keys: Dict[str, Union[str, int]]:
            A dictionary of keys used to identify the data to be deleted.
        """
        search_keys["user"] = user_name
        await self._purge_user_data(search_keys)
        logger.info(
            "Deleted files from the search index and MongoDB with keys: %s", search_keys
        )

    def catalogue_entry(self, doc: Dict[str, Any]) -> str:
        """One intake catalogue entry as indented JSON."""
        return json.dumps(self._process_catalogue_result(doc), indent=3)
