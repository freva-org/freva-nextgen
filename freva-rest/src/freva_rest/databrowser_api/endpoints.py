"""Main script that runs the rest API."""

import uuid
from typing import Annotated, Dict, List, Literal, Optional, Union, cast

from fastapi import (
    Body,
    HTTPException,
    Path,
    Query,
    Request,
    Response,
    status,
)
from fastapi.responses import (
    JSONResponse,
    PlainTextResponse,
    StreamingResponse,
)
from py_oidc_auth import IDToken as TokenPayload
from py_oidc_auth.utils import get_username

from freva_rest.auth import auth, get_system_username
from freva_rest.logger import logger
from freva_rest.rest import app, server_config

from ..utils.base_utils import ReductionDict
from ..utils.presign_utils import MAX_TTL_SECONDS, MIN_TTL_SECONDS
from .core import DatabrowserSearch
from .schema import (
    AddUserDataRequestBody,
    FlavourDefinition,
    FlavourDeleteResponse,
    FlavourListResponse,
    FlavourUpdateDefinition,
    Required,
    SearchFlavours,
    SearchResult,
    SolrSchema,
)
from .services import Flavour
from .stac import STAC
from .zarr import publish_docs, zarr_response


@app.get(
    "/api/freva-nextgen/databrowser/overview",
    tags=["Data search"],
    status_code=200,
    response_model=SearchFlavours,
)
async def overview(
    current_user: Optional[TokenPayload] = auth.optional(),
    request: Request = Required,
) -> SearchFlavours:
    """Get all available search flavours and their attributes.

    This endpoint allows you to retrieve an overview of the different
    Data Reference Syntax (DRS) standards implemented in the Freva Databrowser
    REST API. The DRS standards define the structure and metadata organisation
    for climate datasets, and each standard offers specific attributes for
    searching and filtering datasets.

    **Note:** Authentication required to access personal flavours.
    """
    user_name = (
        await get_username(current_user, dict(request.headers), auth.config) or "global"
    )
    flavour_instance = Flavour(server_config)
    all_flavour_responses = await flavour_instance.get_all_flavours(user_name)
    search = DatabrowserSearch(server_config)
    return await search.overview_process(all_flavour_responses, user_name)


@app.get(
    "/api/freva-nextgen/databrowser/metadata-search/{flavour}/{uniq_key}",
    tags=["Data search"],
    status_code=200,
    response_model=SearchResult,
    responses={
        422: {"description": "Invalid flavour or search keys."},
        503: {"description": "Search backend error"},
    },
)
async def metadata_search(
    flavour: str = SolrSchema.path_params["flavour"],
    uniq_key: Literal["file", "uri"] = SolrSchema.path_params["uniq_key"],
    multi_version: Annotated[bool, SolrSchema.params["multi_version"]] = False,
    translate: Annotated[bool, SolrSchema.params["translate"]] = True,
    facets: Annotated[Union[List[str], None], SolrSchema.params["facets"]] = None,
    request: Request = Required,
    current_user: Optional[TokenPayload] = auth.optional(),
) -> JSONResponse:
    """Query the available metadata.

    This endpoint allows you to search metadata (facets) based on the
    specified Data Reference Syntax (DRS) standard (`flavour`) and the type of
    search result (`uniq_key`), which can be either `file` or `uri`.
    Facets represent the metadata categories associated with the climate
    datasets, such as experiment, model, institute, and more. This method
    provides a comprehensive view of the available facets and their
    corresponding counts based on the provided search criteria.

    **Note:** Authentication required to access personal flavours.
    """
    user_name = (
        await get_username(current_user, dict(request.headers), auth.config) or "global"
    )
    search = await DatabrowserSearch.validate_parameters(
        server_config,
        flavour=flavour,
        uniq_key=uniq_key,
        multi_version=multi_version,
        translate=translate,
        start=0,
        user_name=user_name,
        **SolrSchema.process_parameters(request),
    )
    status_code, result = await search.extended_search(
        facets,
        max_results=0,
        use_cache=False,
        set_cache=False,
    )
    await search.store_results(result.total_count, status_code)
    output = result.model_dump()
    _ = output.pop("search_results", "")
    return JSONResponse(content=output, status_code=status_code)


@app.get(
    "/api/freva-nextgen/databrowser/data-search/{flavour}/{uniq_key}",
    tags=["Data search"],
    status_code=200,
    responses={
        422: {"description": "Invalid flavour or search keys."},
        503: {"description": "Search backend error"},
    },
    response_class=PlainTextResponse,
)
async def data_search(
    flavour: str = SolrSchema.path_params["flavour"],
    uniq_key: Literal["file", "uri"] = SolrSchema.path_params["uniq_key"],
    start: Annotated[int, SolrSchema.params["start"]] = 0,
    multi_version: Annotated[bool, SolrSchema.params["multi_version"]] = False,
    translate: Annotated[bool, SolrSchema.params["translate"]] = True,
    request: Request = Required,
    current_user: Optional[TokenPayload] = auth.optional(),
) -> StreamingResponse:
    """Search for datasets.

    This endpoint allows you to search for climate datasets based on the
    specified Data Reference Syntax (DRS) standard (`flavour`) and the type of
    search result (`uniq_key`), which can be either "file" or "uri". The
    `databrowser` method provides a flexible and efficient way to query
    datasets matching specific search criteria and retrieve a list of data
    files or locations that meet the query parameters.

    **Note:** Authentication required to access personal flavours.
    """
    user_name = (
        await get_username(current_user, dict(request.headers), auth.config) or "global"
    )
    search = await DatabrowserSearch.validate_parameters(
        server_config,
        flavour=flavour,
        uniq_key=uniq_key,
        start=start,
        multi_version=multi_version,
        translate=translate,
        user_name=user_name,
        **SolrSchema.process_parameters(request),
    )
    status_code, total_count = await search.init_stream()
    await search.store_results(total_count, status_code)
    return StreamingResponse(
        search.stream_response(),
        status_code=status_code,
        media_type="text/plain",
    )


@app.get(
    "/api/freva-nextgen/databrowser/intake-catalogue/{flavour}/{uniq_key}",
    tags=["Data search"],
    status_code=200,
    responses={
        422: {"description": "Invalid flavour or search keys."},
        503: {"description": "Search backend error"},
    },
    response_class=JSONResponse,
)
async def intake_catalogue(
    flavour: str = SolrSchema.path_params["flavour"],
    uniq_key: Literal["file", "uri"] = SolrSchema.path_params["uniq_key"],
    start: Annotated[int, SolrSchema.params["start"]] = 0,
    multi_version: Annotated[bool, SolrSchema.params["multi_version"]] = False,
    translate: Annotated[bool, SolrSchema.params["translate"]] = True,
    max_results: Annotated[int, SolrSchema.params["max_results"]] = -1,
    request: Request = Required,
    current_user: Optional[TokenPayload] = auth.optional(),
) -> StreamingResponse:
    """Create an intake catalogue from a freva search.

    This endpoint generates an intake-esm catalogue in JSON format from a
    `freva` search. The catalogue includes metadata about the datasets found in
    the search results. Intake-esm is a data cataloging system that allows
    easy organization, discovery, and access to Earth System Model (ESM) data.
    The generated catalogue can be used by tools compatible with intake-esm,
    such as Pangeo.

    **Note:** Authentication required to access personal flavours.
    """
    user_name = (
        await get_username(current_user, dict(request.headers), auth.config) or "global"
    )
    search = await DatabrowserSearch.validate_parameters(
        server_config,
        flavour=flavour,
        uniq_key=uniq_key,
        start=start,
        multi_version=multi_version,
        translate=translate,
        user_name=user_name,
        **SolrSchema.process_parameters(request),
    )
    status_code, result = await search.init_intake_catalogue()
    await search.store_results(result.total_count, status_code)
    if result.total_count == 0:
        raise HTTPException(status_code=404, detail="No results found.")
    if result.total_count > max_results and max_results > 0:
        raise HTTPException(status_code=413, detail="Result stream too big.")
    file_name = f"IntakeEsmCatalogue_{str(uuid.uuid4())[:8]}_{uniq_key}.json"
    return StreamingResponse(
        search.intake_catalogue(result.catalogue),
        status_code=status_code,
        media_type="application/x-ndjson",
        headers={"Content-Disposition": f'attachment; filename="{file_name}"'},
    )


@app.get(
    "/api/freva-nextgen/databrowser/stac-catalogue/{flavour}/{uniq_key}",
    tags=["Data search"],
    status_code=200,
    responses={
        413: {"description": "Result stream too big."},
        422: {"description": "Invalid flavour or search keys."},
        503: {"description": "Search backend error"},
        500: {"description": "Internal server error"},
    },
    response_class=Response,
)
async def stac_catalogue(
    flavour: str = SolrSchema.path_params["flavour"],
    uniq_key: Literal["file", "uri"] = SolrSchema.path_params["uniq_key"],
    start: Annotated[int, SolrSchema.params["start"]] = 0,
    multi_version: Annotated[bool, SolrSchema.params["multi_version"]] = False,
    translate: Annotated[bool, SolrSchema.params["translate"]] = True,
    max_results: Annotated[int, SolrSchema.params["max_results"]] = -1,
    request: Request = Required,
    current_user: Optional[TokenPayload] = auth.optional(),
) -> Response:
    """Create a STAC catalogue from a freva search.

    This endpoint transforms Freva databrowser search results into a Static
    SpatioTemporal Asset Catalog (STAC). STAC is an open standard for geospatial
    data catalouging, enabling consistent discovery and access of climate
    datasets, satellite imagery and spatiotemporal data. It provides a
    common language for describing geospatial information and related metadata.

    **Note:** Authentication required to access personal flavours.
    """
    user_name = (
        await get_username(current_user, dict(request.headers), auth.config) or "global"
    )
    stac_instance = await STAC.validate_parameters(
        server_config,
        flavour=flavour,
        uniq_key=uniq_key,
        start=start,
        multi_version=multi_version,
        translate=translate,
        user_name=user_name,
        **SolrSchema.process_parameters(request),
    )
    status_code, total_count = await stac_instance.validate_stac()
    await stac_instance.store_results(total_count, status_code)
    if total_count == 0:
        raise HTTPException(status_code=404, detail="No results found.")
    if total_count > max_results and max_results > 0:
        raise HTTPException(status_code=413, detail="Result stream too big.")

    collection_id = f"Dataset-{(f'{str(uuid.uuid4())}')[:18]}"
    await stac_instance.init_stac_catalogue(request)
    file_name = f"stac-catalog-{collection_id}-{str(uuid.uuid4())[:8]}.zip"
    return StreamingResponse(
        stac_instance.stream_stac_catalogue(collection_id, total_count),
        media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="{file_name}"'},
    )


@app.get(
    "/api/freva-nextgen/databrowser/extended-search/{flavour}/{uniq_key}",
    include_in_schema=False,
)
async def extended_search(
    flavour: str = SolrSchema.path_params["flavour"],
    uniq_key: Literal["file", "uri"] = SolrSchema.path_params["uniq_key"],
    start: Annotated[int, SolrSchema.params["start"]] = 0,
    multi_version: Annotated[bool, SolrSchema.params["multi_version"]] = False,
    translate: Annotated[bool, SolrSchema.params["translate"]] = True,
    max_results: Annotated[int, SolrSchema.params["batch_size"]] = 150,
    zarr_stream: Annotated[
        bool,
        Query(description="Enable zarr streaming functionality", alias="zarr_stream"),
    ] = False,
    facets: Annotated[Union[List[str], None], SolrSchema.params["facets"]] = None,
    fields: Annotated[Union[List[str], None], SolrSchema.params["fields"]] = None,
    request: Request = Required,
    current_user: Optional[TokenPayload] = auth.optional(),
) -> JSONResponse:
    """This endpoint is used by the databrowser web ui client."""
    user_name = (
        await get_username(current_user, dict(request.headers), auth.config) or "global"
    )
    search = await DatabrowserSearch.validate_parameters(
        server_config,
        flavour=flavour,
        uniq_key=uniq_key,
        start=start,
        multi_version=multi_version,
        translate=translate,
        user_name=user_name,
        **SolrSchema.process_parameters(request),
    )

    if "zarr-stream" not in server_config.services:
        zarr_stream = False
    username = await get_system_username(current_user)
    if zarr_stream and current_user is None:
        logger.error("User not authenticated for zarr stream.")
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="User not authenticated for zarr streaming.",
        )
    status_code, result = await search.extended_search(
        facets,
        max_results=max_results,
        fields=fields,
    )
    if zarr_stream:
        await publish_docs(result.search_results, uniq_key, username=username)
    await search.store_results(result.total_count, status_code)
    return JSONResponse(content=result.model_dump(), status_code=status_code)


@app.get(
    "/api/freva-nextgen/databrowser/load/{flavour}",
    status_code=status.HTTP_201_CREATED,
    tags=["Load data"],
    responses={
        401: {"description": "Unauthorised / not a valid token."},
        422: {"description": "Invalid flavour or search keys."},
        503: {"description": "Search backend error"},
    },
    response_class=PlainTextResponse,
)
async def load_data(
    flavour: str = SolrSchema.path_params["flavour"],
    start: Annotated[int, SolrSchema.params["start"]] = 0,
    multi_version: Annotated[bool, SolrSchema.params["multi_version"]] = False,
    translate: Annotated[bool, SolrSchema.params["translate"]] = True,
    catalogue_type: Annotated[
        Literal["intake", None],
        Query(
            title="Catalogue type",
            alias="catalogue-type",
            description=("Set the type of catalogue you want to create from thisquery"),
        ),
    ] = None,
    public: Annotated[
        bool,
        Query(
            title="Public Zarr.",
            description="Create a pre-signed zarr url that is public",
        ),
    ] = False,
    ttl_seconds: Annotated[
        int,
        Query(
            title="TTL of Public Zarr.",
            description="Time in seconds the public zarr url is valid for.",
            ge=MIN_TTL_SECONDS,
            le=MAX_TTL_SECONDS,
        ),
    ] = 86400,
    access_pattern: Annotated[
        Literal["map", "time_series"],
        Query(
            title="Access Pattern",
            description="Optimize the chunks for this access pattern.",
            examples=["time_series"],
        ),
    ] = "map",
    map_primary_chunksize: Annotated[
        int,
        Query(
            title="Chunk sizes of the primary dimension.",
            description=(
                "If access pattern is ``map`` set the chunk sizes of "
                " the primary axis (e.g time)."
            ),
            examples=[100],
        ),
    ] = 1,
    reload: Annotated[
        bool,
        Query(
            title="Reload dataset",
            description=(
                "Force a server-side cache refresh. By default, "
                "data store requests are cached to improve performance. "
                "Set to ``true`` to bypass the cache and fetch fresh data."
            ),
            examples=[True],
        ),
    ] = False,
    chunk_size: Annotated[
        float,
        Query(
            title="Chunk size",
            description="Target chunk size in megabytes",
            examples=[100.5],
        ),
    ] = 16.0,
    time_freq: Annotated[
        Optional[
            Literal[
                "hourly",
                "3hourly",
                "6hourly",
                "daily",
                "monthly",
                "seasonal",
                "yearly",
                "decadal",
            ]
        ],
        Query(
            title="Temporal reduction frequency",
            description=(
                "Reduce the time dimension to this target frequency, for "
                "example to stream monthly means instead of daily data. "
                "Reduced stores are CF-decoded and floating point; "
                "unreduced stores are streamed raw."
            ),
            examples=["monthly"],
        ),
    ] = None,
    time_method: Annotated[
        Optional[Literal["mean", "sum", "min", "max", "std", "var", "median", "count"]],
        Query(
            title="Temporal reduction method",
            description=(
                "How to reduce each time group. Requires ``time_freq``. "
                "Defaults to ``mean``."
            ),
            examples=["mean"],
        ),
    ] = None,
    climatology: Annotated[
        bool,
        Query(
            title="Climatology instead of resampling",
            description=(
                "If false (default) ``time_freq`` resamples: one value per "
                "calendar period in the record. If true it builds a "
                "climatology: one value per period of the year, over the "
                "whole record."
            ),
            examples=[False],
        ),
    ] = False,
    min_coverage: Annotated[
        float,
        Query(
            title="Minimum valid fraction per group",
            description=(
                "Mask an output step unless at least this fraction of its "
                "source time steps were valid."
            ),
            ge=0.0,
            le=1.0,
            examples=[0.8],
        ),
    ] = 0.0,
    dtype: Annotated[
        Literal["float32", "float64", "keep"],
        Query(
            title="Output dtype of reduced variables",
            description=(
                "Only applied when ``time_freq`` is set. CF-decoding packed "
                "data promotes to ``float64``, which quadruples the "
                "transferred bytes for no gain in precision."
            ),
            examples=["float32"],
        ),
    ] = "float32",
    request: Request = Required,
    current_user: TokenPayload = auth.required(),
) -> StreamingResponse:
    """Search for datasets and stream the results as zarr.

    This endpoint works essentially just like the `data-search` endpoint with
    the only difference that you will get endpoints to `zarr` urls.
    You can use these endpoints to access data via http.

    **Note:** The urls are only temporary and will be invalidated.
    """
    if "zarr-stream" not in (server_config.services or []):
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service not enabled.",
        )
    user_name = (
        await get_username(current_user, dict(request.headers), auth.config) or "global"
    )
    search = await DatabrowserSearch.validate_parameters(
        server_config,
        flavour=flavour,
        uniq_key="uri",
        start=start,
        multi_version=multi_version,
        translate=translate,
        user_name=user_name,
        **SolrSchema.process_parameters(
            request,
            "catalogue-type",
            "ttl_seconds",
            "public",
            "access_pattern",
            "map_primary_chunksize",
            "reload",
            "chunk_size",
            "time_freq",
            "time_method",
            "climatology",
            "min_coverage",
            "dtype",
        ),
    )
    _, total_count = await search.init_stream()
    status_code = status.HTTP_201_CREATED
    if total_count < 1:
        status_code = status.HTTP_400_BAD_REQUEST
    await search.store_results(total_count, status_code)
    return StreamingResponse(
        zarr_response(
            search,
            catalogue_type,
            total_count,
            public=public,
            ttl_seconds=ttl_seconds,
            access_pattern=access_pattern,
            map_primary_chunksize=map_primary_chunksize,
            reload=reload,
            # NOTE: chunk_size was accepted as a query parameter but never
            # forwarded, so --chunk-size silently did nothing on this route.
            chunk_size=chunk_size,
            reduction_plan=cast(
                ReductionDict,
                {
                    k: v
                    for k, v in {
                        "time_freq": time_freq,
                        "time_method": time_method,
                        "climatology": climatology,
                        "min_coverage": min_coverage,
                        "dtype": dtype if time_freq else None,
                    }.items()
                    if v
                },
            )
            or None,
            username=await get_system_username(current_user),
        ),
        status_code=status_code,
        media_type="text/plain",
    )


@app.post(
    "/api/freva-nextgen/databrowser/userdata",
    status_code=status.HTTP_202_ACCEPTED,
    tags=["User data"],
    response_class=JSONResponse,
    responses={
        401: {"description": "Unauthorised / not a valid token."},
        500: {"description": "Search backend error"},
    },
)
async def post_user_data(
    payload: Annotated[AddUserDataRequestBody, Body(...)],
    current_user: TokenPayload = auth.required(),
) -> Dict[str, str]:
    """Index your own metadata and make it searchable.


    With help of this endpoint you can add your own data to the search index.
    After the data has been successfully added you can use the other endpoints
    like `data-search` or `metadata-search` to search for the data you've
    indexed.
    """
    search = DatabrowserSearch(server_config)
    try:
        try:
            validated_user_metadata = await search._validate_user_metadata(
                payload.user_metadata
            )
        except HTTPException as error:
            raise HTTPException(
                status_code=422,
                detail=f"Invalid payload data: {error}",
            )
        status_msg = await search.add_user_metadata(
            cast(str, current_user.preferred_username),
            validated_user_metadata,
            facets=payload.facets,
        )
    except Exception as error:
        logger.exception(
            "An unexpected error occurred while adding user data: %s", error
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred while adding user data: {error}",
        )
    return {"status": str(status_msg)}


@app.delete(
    "/api/freva-nextgen/databrowser/userdata",
    status_code=status.HTTP_202_ACCEPTED,
    tags=["User data"],
    responses={
        401: {"description": "Unauthorised / not a valid token."},
        500: {"description": "Search backend error."},
    },
    response_class=JSONResponse,
)
async def delete_user_data(
    payload: Dict[str, Union[str, int]] = Body(
        ...,
        examples=[
            {
                "project": "user-data",
                "product": "new",
                "institute": "globe",
            }
        ],
    ),
    current_user: TokenPayload = auth.required(),
) -> Dict[str, str]:
    """This endpoint lets you delete metadata that has been indexed."""
    search = DatabrowserSearch(server_config)
    try:
        await search.delete_user_metadata(
            cast(str, current_user.preferred_username), payload
        )
    except Exception as error:
        logger.exception("Failed to delete user data: %s", error)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to delete user data: {error}",
        )

    return {"status": "User data has been deleted successfully from the databrowser."}


@app.post(
    "/api/freva-nextgen/databrowser/flavours",
    tags=["Data search"],
    status_code=201,
    response_class=JSONResponse,
    responses={
        401: {"description": "Unauthorised / not a valid token."},
        422: {"description": "Invalid flavour definition."},
        403: {
            "description": "Forbidden - only admin users can create global flavours."
        },
        409: {"description": "Conflict - flavour already exists."},
        500: {"description": "Internal server error - failed to add flavour."},
    },
)
async def add_custom_flavour(
    flavour_def: FlavourDefinition,
    request: Request = Required,
    current_user: TokenPayload = auth.required(),
) -> Dict[str, str]:
    """Add a new custom flavour definition.

    This endpoint allows authenticated users to create custom flavour definitions
    that map freva facet names to their preferred naming conventions. Personal
    flavours are only visible to the creating user, while global flavours are
    available to all users. Only administrators can create global flavours.

    The custom flavour can then be used in other databrowser endpoints by
    specifying the flavour name, enabling customized facet naming for search
    results and metadata.
    """
    user_name = (
        await get_username(current_user, dict(request.headers), auth.config) or "global"
    )
    if flavour_def.is_global and not server_config.is_admin_user(current_user):
        logger.error(
            "Unauthorized attempt to create global flavour by user: %s",
            user_name,
        )
        raise HTTPException(
            status_code=403, detail="Only admin users can create global flavours"
        )
    flavour_instance = Flavour(config=server_config)
    return await flavour_instance.add_flavour(user_name, flavour_def)


@app.put(
    "/api/freva-nextgen/databrowser/flavours/{flavour_name}",
    tags=["Data search"],
    status_code=200,
    response_class=JSONResponse,
    responses={
        401: {"description": "Unauthorised / not a valid token."},
        404: {"description": "Flavour not found."},
        422: {"description": "Invalid flavour definition or name mismatch."},
        403: {
            "description": "Forbidden - only admin users can update global flavours."
        },
        500: {"description": "Internal server error - failed to update flavour."},
    },
)
async def update_custom_flavour(
    flavour_name: str = Path(
        ...,
        description="Name of the flavour to update",
        examples=["nextgem", "custom_project"],
    ),
    flavour_def: FlavourUpdateDefinition = Body(...),
    request: Request = Required,
    current_user: TokenPayload = auth.required(),
) -> Dict[str, str]:
    """Update specific search keys in an existing custom flavour definition.

    This endpoint allows partial updates to flavour mappings. Only the keys
    provided in the mapping will be updated; other keys remain unchanged.
    The flavour_name can also be updated as well if the new name does not
    already exist. Regular users can only update their own personal flavours,
    while administrators can update both their own personal and all global
    flavours.
    """
    user_name = (
        await get_username(current_user, dict(request.headers), auth.config) or "global"
    )
    if flavour_def.is_global and not server_config.is_admin_user(current_user):
        logger.error(
            "Unauthorized attempt to update global flavour by user: %s",
            user_name,
        )
        raise HTTPException(
            status_code=403, detail="Only admin users can update global flavours"
        )
    flavour_instance = Flavour(config=server_config)
    return await flavour_instance.update_flavour(user_name, flavour_name, flavour_def)


@app.get(
    "/api/freva-nextgen/databrowser/flavours",
    tags=["Data search"],
    status_code=200,
    response_model=FlavourListResponse,
    responses={
        401: {"description": "Unauthorised / not a valid token."},
        422: {"description": "Invalid flavour parameters."},
        500: {"description": "Internal server error - failed to retrieve flavours."},
    },
)
async def list_flavours(
    flavour_name: Optional[str] = Query(
        None, description="Filter by specific flavour type", examples=["nextgem"]
    ),
    owner: Optional[str] = Query(
        None,
        description="Filter by owner ('global' or username)",
        examples=["global"],
    ),
    request: Request = Required,
    current_user: Optional[TokenPayload] = auth.optional(),
) -> FlavourListResponse:
    """Get available flavours for the current user.

    This endpoint retrieves all flavours that are accessible to the current user,
    including built-in flavours (freva, cmip5, cmip6, cordex, user) and any custom
    flavours created by the user or made globally available by administrators.

    The results can be optionally filtered by flavour name to get a specific
    flavour, or by owner to show only global flavours or user-specific ones.
    For unauthenticated users, only global flavours are returned.
    """

    user_name = (
        await get_username(current_user, dict(request.headers), auth.config) or "global"
    )
    flavour = Flavour.validate_flavour_parameters(server_config, request)

    all_flavours = await flavour.get_all_flavours(user_name, flavour_name, owner)
    return FlavourListResponse(total=len(all_flavours), flavours=all_flavours)


@app.delete(
    "/api/freva-nextgen/databrowser/flavours/{flavour_name}",
    tags=["Data search"],
    status_code=200,
    response_model=FlavourDeleteResponse,
    responses={
        401: {"description": "Unauthorised / not a valid token."},
        422: {"description": "Invalid flavour name."},
        403: {"description": "Forbidden - cannot delete global flavours."},
        404: {"description": "Flavour not found."},
        500: {"description": "Internal server error - failed to delete flavour."},
    },
)
async def delete_custom_flavour(
    flavour_name: str = Path(
        ...,
        description="Name of the flavour to delete",
        examples=["nextgem", "custom_project"],
    ),
    is_global: Annotated[
        bool, Query(description="Whether the flavour is global (admin only)")
    ] = False,
    request: Request = Required,
    current_user: TokenPayload = auth.required(),
) -> FlavourDeleteResponse:
    """Delete a custom flavour definition.

    This endpoint allows authenticated users to delete custom flavour definitions
    that they have previously created. Regular users can only delete their own
    personal flavours, while administrators can delete both personal and global
    flavours.

    Built-in flavours (freva, cmip5, cmip6, cordex, user) cannot be deleted as
    they are system-defined and always available. Once a custom flavour is
    deleted, it will no longer be available for use in databrowser searches
    and will be removed from the flavour listings.
    """
    user_name = (
        await get_username(current_user, dict(request.headers), auth.config) or "global"
    )
    if is_global and not server_config.is_admin_user(current_user):
        logger.error(
            "Unauthorized attempt to create global flavour by user: %s",
            user_name,
        )
        raise HTTPException(
            status_code=403, detail="Only admin users can create global flavours"
        )

    flavour_instance = Flavour(config=server_config)
    return await flavour_instance.delete_flavour(user_name, flavour_name, is_global)
