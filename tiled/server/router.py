import collections
import dataclasses
import inspect
import math
import os
import stat
import warnings
from collections.abc import Callable, Iterable
from datetime import UTC, datetime, timedelta
from functools import cache, partial
from pathlib import Path
from typing import Literal, TypeVar
from urllib.parse import quote

import anyio
import packaging
import pydantic_settings
from fastapi import (
    APIRouter,
    Body,
    Depends,
    HTTPException,
    Query,
    Request,
    Response,
    Security,
    WebSocket,
)
from fastapi.responses import FileResponse
from jmespath.exceptions import JMESPathError
from json_merge_patch import merge as apply_merge_patch
from jsonpatch import apply_patch as apply_json_patch
from starlette.requests import URL
from starlette.status import (
    HTTP_400_BAD_REQUEST,
    HTTP_401_UNAUTHORIZED,
    HTTP_403_FORBIDDEN,
    HTTP_404_NOT_FOUND,
    HTTP_405_METHOD_NOT_ALLOWED,
    HTTP_406_NOT_ACCEPTABLE,
    HTTP_410_GONE,
    HTTP_415_UNSUPPORTED_MEDIA_TYPE,
    HTTP_422_UNPROCESSABLE_CONTENT,
    HTTP_500_INTERNAL_SERVER_ERROR,
    HTTP_503_SERVICE_UNAVAILABLE,
)

from tiled.adapters.protocols import AnyAdapter
from tiled.adapters.utils import DataNotReadyError, ShapeMismatchError
from tiled.authenticators import ProxiedOIDCAuthenticator
from tiled.media_type_registration import SerializationRegistry
from tiled.query_registration import QueryRegistry
from tiled.schemas import About
from tiled.server.protocols import ExternalAuthenticator, InternalAuthenticator
from tiled.server.schemas import Principal
from tiled.catalog.adapter import ConcurrentModificationError
from .. import __version__
from ..access_control.protocols import ApprovedAccessTags, normalize_access_tags
from ..links import links_for_node
from ..ndslice import NDBlock, NDSlice
from ..serialization.awkward import zipped_buffer_names
from ..stream_messages import ArrayPatch
from ..structures.core import Spec, StructureFamily
from ..type_aliases import AccessTags, Scopes
from ..utils import (
    BrokenLink,
    UnsafePath,
    contained_path,
    ensure_awaitable,
    patch_mimetypes,
    path_from_uri,
)
from ..validation_registration import ValidationError, ValidationRegistry
from . import schemas
from ._backcompat import (
    access_blob_from_access_tags,
    access_tags_from_patch_request,
    access_tags_from_request,
    client_expects_access_blob,
    legacy_access_blob,
    legacy_access_blob_error,
    parse_python_tiled_client_version,
    strip_asset_fields_for_client,
)
from .authentication import (
    authenticate_websocket_first_message,
    check_scopes,
    get_api_key_websocket,
    get_current_access_tags,
    get_current_access_tags_websocket,
    get_current_principal,
    get_current_principal_websocket,
    get_current_scopes,
    get_current_scopes_websocket,
    get_decoded_access_token_websocket,
    get_session_state,
)
from .connection_pool import get_database_session_factory
from .core import (
    DEPTH_LIMIT,
    NoEntry,
    UnsupportedMediaTypes,
    WrongTypeForRoute,
    apply_search,
    construct_data_response,
    construct_entries_response,
    construct_resource,
    construct_revisions_response,
    get_websocket_envelope_formatter,
    json_or_msgpack,
    resolve_media_type,
)
from .dependencies import (
    PaginationParams,
    expected_shape,
    get_entry,
    get_root_tree,
    offset_param,
    parse_block_param,
    parse_slice_param,
    patch_offset_param,
    patch_shape_param,
    shape_param,
    sorting_param,
)
from .settings import Settings, get_settings
from .utils import (
    filter_for_access,
    get_base_url,
    get_base_url_websocket,
    normalize_root_path,
    record_timing,
)

T = TypeVar("T")

# When an array read fails because the catalog structure is ahead of the data
# actually present on disk (a streaming append in progress), the client is told
# to retry after this many seconds.
ARRAY_RETRY_AFTER_SECONDS = int(os.getenv("TILED_ARRAY_RETRY_AFTER", "1"))


def _patch_route_signature(
    query_registry: QueryRegistry,
) -> Callable[[Callable[..., T]], Callable[..., T]]:
    """
    This is done dynamically at router startup.

    We check the registry of known search query types, which is user
    configurable, and use that to define the allowed HTTP query parameters for
    this route.

    Take a route that accept unspecified search queries as **filters.
    Return a wrapped version of the route that has the supported
    search queries explicitly spelled out in the function signature.

    This has no change in the actual behavior of the function,
    but it enables FastAPI to generate good OpenAPI documentation
    showing the supported search queries.

    """

    def inner(route: Callable[..., T]) -> Callable[..., T]:
        # Build a wrapper so that we can modify the signature
        # without mutating the wrapped original.

        async def route_with_sig(*args, **kwargs):
            return await route(*args, **kwargs)

        # Black magic here! FastAPI bases its validation and auto-generated swagger
        # documentation on the signature of the route function. We do not know what
        # that signature should be at compile-time. We only know it once we have a
        # chance to check the user-configurable registry of query types. Therefore,
        # we modify the signature here, at runtime, just before handing it to
        # FastAPI in the usual way.

        # When FastAPI calls the function with these added parameters, they will be
        # accepted via **filters.

        # Make a copy of the original parameters.
        signature = inspect.signature(route)
        parameters = list(signature.parameters.values())
        # Drop the **filters parameter from the signature.
        del parameters[-1]
        # Add a parameter for each field in each type of query.
        for name, query in query_registry.name_to_query_type.items():
            for field in dataclasses.fields(query):
                # Skip server-internal fields: they are populated on the
                # server side (not by clients) and must not become URL query
                # parameters. See e.g. AccessTagsFilter.tag_ids.
                if field.metadata.get("internal"):
                    continue
                # The structured "alias" here is based on
                # https://mglaman.dev/blog/using-json-router-query-your-search-router-indexes
                if getattr(field.type, "__origin__", None) is list:
                    field_type = str
                else:
                    field_type = field.type
                injected_parameter = inspect.Parameter(
                    name=f"filter___{name}___{field.name}",
                    kind=inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    default=Query(
                        None, alias=f"filter[{name}][condition][{field.name}]"
                    ),
                    annotation=list[field_type] | None,
                )
                parameters.append(injected_parameter)
        route_with_sig.__signature__ = signature.replace(parameters=parameters)
        # End black magic

        return route_with_sig

    return inner


def body_deserializer(
    request: Request,
    structure_family: str,
    deserialization_registry: SerializationRegistry,
):
    """The media type of the request body, and the deserializer for it.

    Parameters of the media type, such as a charset, take no part in the
    lookup. Respond with 415 if the request names no media type, or one that
    cannot be deserialized to this structure family.
    """
    media_type = request.headers.get("content-type", "").split(";", 1)[0].strip()
    try:
        deserializer = deserialization_registry.dispatch(structure_family, media_type)
    except ValueError:
        supported = ", ".join(deserialization_registry.media_types(structure_family))
        raise HTTPException(
            status_code=HTTP_415_UNSUPPORTED_MEDIA_TYPE,
            detail=(
                f"The Content-Type {media_type!r} is not supported for "
                f"{structure_family}. Supported: {supported}"
            ),
        )
    return media_type, deserializer


def require_within_bytesize_limit(nbytes: int, settings: Settings) -> None:
    "Respond with 400 if a response of `nbytes` would exceed the configured limit."
    if nbytes > settings.response_bytesize_limit:
        raise HTTPException(
            status_code=HTTP_400_BAD_REQUEST,
            detail=(
                f"Response would exceed {settings.response_bytesize_limit}. "
                "Use slicing ('?slice=...') to request smaller chunks."
            ),
        )


def require_expected_buffers(keys: Iterable[str], expected_keys: set[str]) -> None:
    "Respond with 400 if an uploaded awkward buffer is not one that the form names."
    if unexpected_keys := sorted(set(keys) - expected_keys):
        raise HTTPException(
            status_code=HTTP_400_BAD_REQUEST,
            detail=(
                "The request body contains buffers that are not part of "
                f"this array: {unexpected_keys}"
            ),
        )


def get_router(
    query_registry: QueryRegistry,
    serialization_registry: SerializationRegistry,
    deserialization_registry: SerializationRegistry,
    validation_registry: ValidationRegistry,
    authenticators: dict[str, ExternalAuthenticator | InternalAuthenticator],
) -> APIRouter:
    router = APIRouter()

    @router.get("/", response_model=About)
    async def about(
        request: Request,
        settings: Settings = Depends(get_settings),
    ):
        # TODO The lazy import of entry modules and serializers means that the
        # lists of formats are not populated until they are first used. Not very
        # helpful for discovery! The registration can be made non-lazy, while the
        # imports of the underlying I/O libraries themselves (openpyxl, pillow,
        # etc.) can remain lazy.
        request.state.endpoint = "about"
        base_url = get_base_url(request)
        authentication = {
            "required": not settings.allow_anonymous_access,
        }
        provider_specs = []
        # The name of the "internal" mode used to be "password".
        # This ensures back-compat with older Python clients.
        internal_mode_name = "internal"
        MINIMUM_INTERNAL_PYTHON_CLIENT_VERSION = packaging.version.parse("0.1.0b17")
        client_version = parse_python_tiled_client_version(request)
        if (
            client_version is not None
            and client_version < MINIMUM_INTERNAL_PYTHON_CLIENT_VERSION
        ):
            internal_mode_name = "password"
        for provider, authenticator in authenticators.items():
            if isinstance(authenticator, InternalAuthenticator):
                spec = {
                    "provider": provider,
                    "mode": internal_mode_name,
                    "links": {
                        "auth_endpoint": f"{base_url}/auth/provider/{provider}/token"
                    },
                    "confirmation_message": getattr(
                        authenticator, "confirmation_message", None
                    ),
                }
            elif isinstance(authenticator, ProxiedOIDCAuthenticator):
                spec = {
                    "provider": provider,
                    "mode": "external",
                    "links": {
                        "auth_endpoint": authenticator.device_authorization_endpoint,
                        "authorize_endpoint": f"{base_url}/auth/provider/{provider}/authorize",
                        "client_id": authenticator.device_flow_client_id,
                        "token_endpoint": authenticator.token_endpoint,
                    },
                    "extra_scopes": getattr(authenticator, "extra_scopes", []),
                    "confirmation_message": getattr(
                        authenticator, "confirmation_message", None
                    ),
                }
            elif isinstance(authenticator, ExternalAuthenticator):
                spec = {
                    "provider": provider,
                    "mode": "external",
                    "links": {
                        "auth_endpoint": f"{base_url}/auth/provider/{provider}/authorize"
                    },
                    "confirmation_message": getattr(
                        authenticator, "confirmation_message", None
                    ),
                }
            else:
                # It should be impossible to reach here.
                assert False
            provider_specs.append(spec)

        if provider_specs:
            # If there are *any* authenticaiton providers, these
            # endpoints will be added.
            if isinstance(authenticator, ProxiedOIDCAuthenticator):
                refresh_session = authenticator.token_endpoint
                logout_endpoint = authenticator.end_session_endpoint
            else:
                refresh_session = f"{base_url}/auth/session/refresh"
                logout_endpoint = f"{base_url}/auth/logout"

            authentication["links"] = {
                "whoami": f"{base_url}/auth/whoami",
                "apikey": f"{base_url}/auth/apikey",
                "refresh_session": refresh_session,
                "revoke_session": f"{base_url}/auth/session/revoke/{{session_id}}",
                "logout": logout_endpoint,
            }
        authentication["providers"] = provider_specs

        return json_or_msgpack(
            request,
            About(
                library_version=__version__,
                api_version=0,
                formats={
                    structure_family: list(
                        serialization_registry.media_types(structure_family)
                    )
                    for structure_family in serialization_registry.structure_families
                },
                aliases={
                    structure_family: serialization_registry.aliases(structure_family)
                    for structure_family in serialization_registry.structure_families
                },
                queries=list(query_registry.name_to_query_type),
                authentication=authentication,
                links={
                    "self": base_url,
                    "documentation": f"{base_url}/docs",
                },
                meta={
                    "root_path": normalize_root_path(request.scope.get("root_path"))
                    + "/api"
                },
            ).model_dump(),
            expires=datetime.now(UTC) + timedelta(seconds=600),
        )

    @router.get(
        "/search/{path:path}",
        response_model=schemas.Response[
            list[schemas.Resource[schemas.NodeAttributes, dict, dict]],
            schemas.PaginationLinks,
            dict,
        ],
    )
    @_patch_route_signature(query_registry)
    async def search(
        request: Request,
        path: str,
        fields: list[schemas.EntryFields] | None = Query(list(schemas.EntryFields)),
        select_metadata: str | None = Query(None),
        page: PaginationParams = Depends(),
        sort: list[tuple[str, Literal[1, -1]]] | None = Depends(sorting_param),
        max_depth: int | None = Query(None, ge=0, le=DEPTH_LIMIT),
        omit_links: bool = Query(False),
        include_data_sources: bool = Query(False),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        settings: Settings = Depends(get_settings),
        _=Security(check_scopes, scopes=["read:metadata"]),
        **filters,
    ):
        entry = await get_entry(
            path,
            ["read:metadata"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.container},
            getattr(request.app.state, "access_policy", None),
        )
        request.state.endpoint = "search"
        try:
            (
                response,
                metadata_stale_at,
                must_revalidate,
            ) = await construct_entries_response(
                query_registry,
                entry,
                "/search",
                path,
                page,
                fields,
                select_metadata,
                omit_links,
                include_data_sources,
                filters,
                sort,
                get_base_url(request),
                resolve_media_type(request),
                max_depth=max_depth,
                exact_count_limit=settings.exact_count_limit,
            )
            # NOTE: Back-compatibility for clients older than v0.2.4
            response_model_dump = _model_dump_backcompat(request, response)

            # We only get one Expires header, so if different parts
            # of this response become stale at different times, we
            # cite the earliest one.
            entries_stale_at = getattr(entry, "entries_stale_at", None)
            headers = {}
            if (metadata_stale_at is None) or (entries_stale_at is None):
                expires = None
            else:
                expires = min(metadata_stale_at, entries_stale_at)
            if must_revalidate:
                headers["Cache-Control"] = "must-revalidate"
            return json_or_msgpack(
                request,
                response_model_dump,
                expires=expires,
                headers=headers,
            )
        except BrokenLink as err:
            raise HTTPException(status_code=HTTP_410_GONE, detail=err.args[0])
        except NoEntry:
            raise HTTPException(status_code=HTTP_404_NOT_FOUND, detail="No such entry.")
        except WrongTypeForRoute as err:
            raise HTTPException(status_code=HTTP_404_NOT_FOUND, detail=err.args[0])
        except JMESPathError as err:
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST,
                detail=f"Malformed 'select_metadata' parameter raised JMESPathError: {err}",
            )

    @router.get(
        "/search-deep/{path:path}",
        response_model=schemas.Response[
            list[schemas.Resource[schemas.NodeAttributes, dict, dict]],
            schemas.PaginationLinks,
            dict,
        ],
    )
    @_patch_route_signature(query_registry)
    async def search_deep(
        request: Request,
        path: str,
        fields: list[schemas.EntryFields] | None = Query(list(schemas.EntryFields)),
        select_metadata: str | None = Query(None),
        page: PaginationParams = Depends(),
        sort: list[tuple[str, Literal[1, -1]]] | None = Depends(sorting_param),
        max_depth: int | None = Query(
            None,
            ge=1,
            le=64,
            description="Maximum number of levels below `path` to search.",
        ),
        omit_links: bool = Query(False),
        include_data_sources: bool = Query(False),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        settings: Settings = Depends(get_settings),
        _=Security(check_scopes, scopes=["read:metadata"]),
        **filters,
    ):
        """
        Search all descendants of this node (at any depth), not just direct children.

        See https://github.com/bluesky/tiled/issues/1368
        """
        entry = await get_entry(
            path,
            ["read:metadata"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.container},
            getattr(request.app.state, "access_policy", None),
        )
        if sort:
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST,
                detail="Sorting is not supported for deep search.",
            )
        if not hasattr(entry, "search_deep"):
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST,
                detail="This Tree does not support deep search.",
            )
        try:
            entry = entry.search_deep(max_depth=max_depth)
        except (NotImplementedError, ValueError) as err:
            raise HTTPException(status_code=HTTP_400_BAD_REQUEST, detail=str(err))
        if hasattr(entry, "map_mounts"):
            # Mounted catalogs are reached by walking, not by `get_entry`, so
            # the access policy has not been applied to them yet.
            entry = await entry.map_mounts(
                partial(
                    filter_for_access,
                    access_policy=getattr(request.app.state, "access_policy", None),
                    principal=principal,
                    authn_access_tags=authn_access_tags,
                    authn_scopes=authn_scopes,
                    scopes=["read:metadata"],
                    metrics=request.state.metrics,
                )
            )
        request.state.endpoint = "search"
        try:
            (
                response,
                metadata_stale_at,
                must_revalidate,
            ) = await construct_entries_response(
                query_registry,
                entry,
                "/search-deep",
                path,
                page,
                fields,
                select_metadata,
                omit_links,
                include_data_sources,
                filters,
                None,  # Sorting is not yet supported for deep search.
                get_base_url(request),
                resolve_media_type(request),
                max_depth=None,
                exact_count_limit=settings.exact_count_limit,
                deep=True,
            )
            response_model_dump = _model_dump_backcompat(request, response)

            entries_stale_at = getattr(entry, "entries_stale_at", None)
            headers = {}
            if (metadata_stale_at is None) or (entries_stale_at is None):
                expires = None
            else:
                expires = min(metadata_stale_at, entries_stale_at)
            if must_revalidate:
                headers["Cache-Control"] = "must-revalidate"
            return json_or_msgpack(
                request,
                response_model_dump,
                expires=expires,
                headers=headers,
            )
        except BrokenLink as err:
            raise HTTPException(status_code=HTTP_410_GONE, detail=err.args[0])
        except NoEntry:
            raise HTTPException(status_code=HTTP_404_NOT_FOUND, detail="No such entry.")
        except WrongTypeForRoute as err:
            raise HTTPException(status_code=HTTP_404_NOT_FOUND, detail=err.args[0])
        except JMESPathError as err:
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST,
                detail=f"Malformed 'select_metadata' parameter raised JMESPathError: {err}",
            )

    @router.get(
        "/distinct/{path:path}",
        response_model=schemas.GetDistinctResponse,
    )
    @_patch_route_signature(query_registry)
    async def distinct(
        path: str,
        request: Request,
        structure_families: bool = False,
        specs: bool = False,
        metadata: list[str] | None = Query(default=[]),
        counts: bool = False,
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["read:metadata"]),
        **filters,
    ):
        entry = await get_entry(
            path,
            ["read:metadata"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            None,
            getattr(request.app.state, "access_policy", None),
        )
        if hasattr(entry, "get_distinct"):
            filtered = await apply_search(entry, filters, query_registry)
            distinct = await ensure_awaitable(
                filtered.get_distinct, metadata, structure_families, specs, counts
            )

            return json_or_msgpack(
                request,
                schemas.GetDistinctResponse.model_validate(distinct).model_dump(),
            )
        else:
            raise HTTPException(
                status_code=HTTP_405_METHOD_NOT_ALLOWED,
                detail="This node does not support distinct.",
            )

    @router.get(
        "/metadata/{path:path}",
        response_model=schemas.Response[
            schemas.Resource[schemas.NodeAttributes, dict, dict], dict, dict
        ],
    )
    async def metadata(
        request: Request,
        path: str,
        fields: list[schemas.EntryFields] | None = Query(list(schemas.EntryFields)),
        select_metadata: str | None = Query(None),
        max_depth: int | None = Query(None, ge=0, le=DEPTH_LIMIT),
        omit_links: bool = Query(False),
        include_data_sources: bool = Query(False),
        root_path: bool = Query(False),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        settings: Settings = Depends(get_settings),
        _=Security(check_scopes, scopes=["read:metadata"]),
    ):
        """Fetch the metadata and structure information for one entry"""
        entry = await get_entry(
            path,
            ["read:metadata"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            None,
            getattr(request.app.state, "access_policy", None),
        )
        request.state.endpoint = "metadata"
        base_url = get_base_url(request)
        path_parts = [segment for segment in path.split("/") if segment]
        try:
            resource = await construct_resource(
                base_url,
                path_parts,
                entry,
                fields,
                select_metadata,
                omit_links,
                include_data_sources,
                resolve_media_type(request),
                max_depth=max_depth,
                exact_count_limit=settings.exact_count_limit,
            )
        except BrokenLink as err:
            raise HTTPException(status_code=HTTP_410_GONE, detail=err.args[0])
        except JMESPathError as err:
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST,
                detail=f"Malformed 'select_metadata' parameter raised JMESPathError: {err}",
            )
        meta = {"root_path": request.scope.get("root_path") or "/"} if root_path else {}
        response = schemas.Response(data=resource, meta=meta)

        # NOTE: Back-compatibility for clients older than v0.2.4
        response_model_dump = _model_dump_backcompat(request, response)
        return json_or_msgpack(
            request,
            response_model_dump,
            expires=getattr(entry, "metadata_stale_at", None),
        )

    @router.get(
        "/array/block/{path:path}", response_model=schemas.Response, name="array block"
    )
    async def array_block(
        request: Request,
        path: str,
        block: NDBlock = Depends(parse_block_param),
        slice: NDSlice = Depends(parse_slice_param),
        expected_shape=Depends(expected_shape),
        format: str | None = None,
        filename: str | None = None,
        settings: Settings = Depends(get_settings),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["read:data"]),
    ):
        """
        Fetch a chunk of array-like data.
        """
        entry = await get_entry(
            path,
            ["read:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.array, StructureFamily.sparse},
            getattr(request.app.state, "access_policy", None),
        )
        shape, chunks = entry.structure().shape, entry.structure().chunks
        ndim = len(shape)

        # Check that request block matches the chunks dimensionality
        if block == () and ndim > 0:
            raise HTTPException(
                status_code=HTTP_422_UNPROCESSABLE_CONTENT,
                detail=f"Requested scalar but shape is {shape}",
            )
        if len(block) != ndim:
            raise HTTPException(
                status_code=HTTP_422_UNPROCESSABLE_CONTENT,
                detail=(
                    f"Block parameter must have {ndim} comma-separated parameters, "
                    f"corresponding to the dimensions of this {ndim}-dimensional array."
                ),
            )
        if not block.is_valid_for_shape(tuple(map(len, chunks))):
            raise HTTPException(
                status_code=HTTP_422_UNPROCESSABLE_CONTENT,
                detail=(
                    "Block parameter does not match the chunks dimensionality. "
                    f"Expected {ndim} comma-separated integers, "
                    f"that index {chunks}, got {block}."
                ),
            )

        block_shape = block.shape_from_chunks(chunks)
        if not slice.is_valid_for_shape(block_shape):
            raise HTTPException(
                status_code=HTTP_422_UNPROCESSABLE_CONTENT,
                detail=(
                    f"Slice parameter {slice} is not valid for the shape {block_shape} "
                    "that would result from the requested block."
                ),
            )

        # Check if resulting shape matches expected and raise before even loading the data
        resulting_shape = slice.shape_after_slice(block_shape)
        if (expected_shape is not None) and (expected_shape != resulting_shape):
            raise HTTPException(
                status_code=HTTP_422_UNPROCESSABLE_CONTENT,
                detail=(
                    f"The expected shape {expected_shape} does not match the actual shape "
                    f"{resulting_shape} that would result from the requested block and slice."
                ),
            )
        if entry.structure_family == StructureFamily.array:
            # The size is known from the structure; check it before reading.
            itemsize = entry.structure().data_type.to_numpy_dtype().itemsize
            require_within_bytesize_limit(
                math.prod(resulting_shape) * itemsize, settings
            )

        if ndim == 0:
            # Handle special case of numpy scalar.
            with record_timing(request.state.metrics, "read"):
                array = await ensure_awaitable(entry.read)
        else:
            try:
                with record_timing(request.state.metrics, "read"):
                    array = await ensure_awaitable(entry.read_block, block, slice)
            except IndexError:
                raise HTTPException(
                    status_code=HTTP_500_INTERNAL_SERVER_ERROR,
                    detail="Block index out of range",
                )
            except DataNotReadyError as err:
                raise HTTPException(
                    status_code=HTTP_503_SERVICE_UNAVAILABLE,
                    detail=str(err),
                    headers={"Retry-After": str(ARRAY_RETRY_AFTER_SECONDS)},
                )
            except ShapeMismatchError as err:
                raise HTTPException(
                    status_code=HTTP_422_UNPROCESSABLE_CONTENT, detail=str(err)
                )
            # Something is wrong with the shape of the data vs the value in the structure
            if (expected_shape is not None) and (expected_shape != array.shape):
                raise HTTPException(
                    status_code=HTTP_500_INTERNAL_SERVER_ERROR,
                    detail=f"The shape expected from the structure {expected_shape} "
                    f"does not match the actual data shape {array.shape}",
                )
        require_within_bytesize_limit(array.nbytes, settings)
        try:
            with record_timing(request.state.metrics, "pack"):
                return await construct_data_response(
                    entry.structure_family,
                    serialization_registry,
                    array,
                    entry.metadata(),
                    request,
                    format,
                    specs=getattr(entry, "specs", []),
                    expires=getattr(entry, "content_stale_at", None),
                    filename=filename,
                )
        except UnsupportedMediaTypes as err:
            raise HTTPException(status_code=HTTP_406_NOT_ACCEPTABLE, detail=err.args[0])

    @router.get(
        "/array/full/{path:path}", response_model=schemas.Response, name="full array"
    )
    async def array_full(
        path: str,
        request: Request,
        slice: NDSlice = Depends(parse_slice_param),
        expected_shape=Depends(expected_shape),
        format: str | None = None,
        filename: str | None = None,
        settings: Settings = Depends(get_settings),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["read:data"]),
    ):
        """
        Fetch a slice of array-like data.
        """
        entry = await get_entry(
            path,
            ["read:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.array, StructureFamily.sparse},
            getattr(request.app.state, "access_policy", None),
        )
        structure_family = entry.structure_family
        if structure_family == StructureFamily.array:
            # The size is known from the structure; check it before reading.
            structure = entry.structure()
            try:
                shape = slice.shape_after_slice(structure.shape)
            except IndexError:
                raise HTTPException(
                    status_code=HTTP_400_BAD_REQUEST,
                    detail=f"Slice {slice} is out of range for shape {structure.shape}",
                )
            itemsize = structure.data_type.to_numpy_dtype().itemsize
            require_within_bytesize_limit(math.prod(shape) * itemsize, settings)
        # Deferred import because this is not a required dependency of the server
        # for some use cases.
        import numpy

        try:
            with record_timing(request.state.metrics, "read"):
                array = await ensure_awaitable(entry.read, slice)
            if structure_family == StructureFamily.array:
                # Force dask or PIMS or ... to do I/O. Ensure dtype is preserved.
                array = numpy.asarray(
                    array, dtype=entry.structure().data_type.to_numpy_dtype()
                )
        except IndexError:
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST, detail="Block index out of range"
            )
        except DataNotReadyError as err:
            raise HTTPException(
                status_code=HTTP_503_SERVICE_UNAVAILABLE,
                detail=str(err),
                headers={"Retry-After": str(ARRAY_RETRY_AFTER_SECONDS)},
            )
        except ShapeMismatchError as err:
            raise HTTPException(
                status_code=HTTP_422_UNPROCESSABLE_CONTENT, detail=str(err)
            )
        if (expected_shape is not None) and (expected_shape != array.shape):
            raise HTTPException(
                status_code=HTTP_500_INTERNAL_SERVER_ERROR,
                detail=f"The shape expected from the structure {expected_shape} "
                f"does not match the actual data shape {array.shape}",
            )
        require_within_bytesize_limit(array.nbytes, settings)
        try:
            with record_timing(request.state.metrics, "pack"):
                return await construct_data_response(
                    structure_family,
                    serialization_registry,
                    array,
                    entry.metadata(),
                    request,
                    format,
                    specs=getattr(entry, "specs", []),
                    expires=getattr(entry, "content_stale_at", None),
                    filename=filename,
                )
        except UnsupportedMediaTypes as err:
            raise HTTPException(status_code=HTTP_406_NOT_ACCEPTABLE, detail=err.args[0])

    @router.delete("/stream/close/{path:path}")
    async def close_stream(
        request: Request,
        path: str,
        principal: schemas.Principal | None = Depends(get_current_principal),
        root_tree: pydantic_settings.BaseSettings = Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["write:data"]),
    ):
        entry = await get_entry(
            path,
            ["write:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            None,
            getattr(request.app.state, "access_policy", None),
        )
        await entry.close_stream()

    @router.websocket("/stream/single/{path:path}")
    async def websocket_endpoint(
        websocket: WebSocket,
        path: str,
        envelope_format: schemas.EnvelopeFormat = schemas.EnvelopeFormat.json,
        # 0 and -1 both mean "as far back as available".
        start: int | None = Query(None, ge=-1),
        principal: schemas.Principal | None = Depends(get_current_principal_websocket),
        authn_access_tags: AccessTags | None = Depends(
            get_current_access_tags_websocket
        ),
        authn_scopes: Scopes = Depends(get_current_scopes_websocket),
        settings: Settings = Depends(get_settings),
        db_factory: Callable = Depends(get_database_session_factory),
        api_key: str | None = Depends(get_api_key_websocket),
        decoded_access_token: dict | None = Depends(get_decoded_access_token_websocket),
    ):
        root_tree = websocket.app.state.root_tree
        websocket.state.metrics = collections.defaultdict(
            lambda: collections.defaultdict(lambda: 0)
        )

        # If no auth was provided via headers or query params on a server that
        # requires authentication, accept the connection and wait for a "first
        # message" carrying credentials. See Issue #1138.
        # In single-user (API-key-only) mode, principal is legitimately None
        # for valid keys, so we check whether any credentials were provided.
        has_credentials = api_key is not None or decoded_access_token is not None
        needs_first_message_auth = (
            not has_credentials and not settings.allow_anonymous_access
        )
        if needs_first_message_auth:
            await websocket.accept()
            try:
                message = await websocket.receive_json()
            except Exception:
                await websocket.close(code=4001, reason="Expected JSON auth message")
                return
            if not isinstance(message, dict) or message.get("type") != "auth":
                await websocket.close(
                    code=4001, reason='Expected {"type": "auth", ...}'
                )
                return
            (
                success,
                principal,
                authn_access_tags,
                authn_scopes,
            ) = await authenticate_websocket_first_message(
                websocket, message, settings, db_factory
            )
            if not success:
                await websocket.close(code=4003, reason="Authentication failed")
                return

        # Authorization is enforced per route, as for the HTTP routes.
        required_scopes = ["read:data", "read:metadata"]
        if not set(required_scopes).issubset(authn_scopes):
            detail = f"Not enough permissions. Requires scopes {required_scopes}."
            if needs_first_message_auth:
                await websocket.close(code=4003, reason=detail)
                return
            raise HTTPException(status_code=HTTP_401_UNAUTHORIZED, detail=detail)

        entry = await get_entry(
            path,
            required_scopes,
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            {},  # session_state,
            websocket.state.metrics,
            {
                StructureFamily.array,
                StructureFamily.container,
                StructureFamily.ragged,
                StructureFamily.sparse,
                StructureFamily.table,
            },
            getattr(websocket.app.state, "access_policy", None),
        )
        formatter = get_websocket_envelope_formatter(
            envelope_format, entry, deserialization_registry
        )
        base_websocket_url = URL(get_base_url_websocket(websocket))
        scheme = "https" if base_websocket_url.scheme == "wss" else "http"
        path_parts = [segment for segment in path.split("/") if segment]
        path_str = "/".join(quote(part, safe="") for part in path_parts)
        uri = f"{base_websocket_url.replace(scheme=scheme)}/array/full/{path_str}"
        handler = entry.make_ws_handler(websocket, formatter, uri)
        await handler(start, already_accepted=needs_first_message_auth)

    @router.get(
        "/ragged/full/{path:path}", response_model=schemas.Response, name="ragged full"
    )
    async def get_ragged_full(
        request: Request,
        path: str,
        slice: NDSlice = Depends(parse_slice_param),
        format: str | None = None,
        filename: str | None = None,
        settings: Settings = Depends(get_settings),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["read:data"]),
    ):
        entry = await get_entry(
            path=path,
            security_scopes=["read:data"],
            principal=principal,
            authn_access_tags=authn_access_tags,
            authn_scopes=authn_scopes,
            root_tree=root_tree,
            session_state=session_state,
            metrics=request.state.metrics,
            structure_families={StructureFamily.ragged},
            access_policy=getattr(request.app.state, "access_policy", None),
        )
        structure_family = entry.structure_family

        from ..structures.ragged import CanonicalRaggedArray, RaggedSlicingError

        try:
            with record_timing(request.state.metrics, "read"):
                array: CanonicalRaggedArray = await ensure_awaitable(entry.read, slice)
        except RaggedSlicingError as err:
            raise HTTPException(
                status_code=HTTP_422_UNPROCESSABLE_CONTENT,
                detail=(
                    "Cannot apply the requested slice to the given ragged array. "
                    "Try reading the entire array and slice it on the client side instead."
                ),
            ) from err

        require_within_bytesize_limit(array._impl.nbytes, settings)
        try:
            with record_timing(request.state.metrics, "pack"):
                return await construct_data_response(
                    structure_family,
                    serialization_registry,
                    array,
                    entry.metadata(),
                    request,
                    format,
                    specs=getattr(entry, "specs", []),
                    expires=getattr(entry, "content_stale_at", None),
                    filename=filename,
                )
        except UnsupportedMediaTypes as err:
            raise HTTPException(
                status_code=HTTP_406_NOT_ACCEPTABLE, detail=err.args[0]
            ) from err

    @router.put("/ragged/full/{path:path}")
    async def put_ragged_full(
        request: Request,
        path: str,
        persist: bool = Query(True, description="Persist data to storage"),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["write:data"]),
    ):
        entry = await get_entry(
            path,
            ["write:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.ragged},
            getattr(request.app.state, "access_policy", None),
        )
        if not hasattr(entry, "write"):
            raise HTTPException(
                status_code=HTTP_405_METHOD_NOT_ALLOWED,
                detail="This node cannot accept array data.",
            )

        media_type, deserializer = body_deserializer(
            request, "ragged", deserialization_registry
        )

        body = await request.body()
        await ensure_awaitable(
            entry.write, media_type, deserializer, entry, body, persist
        )

        return json_or_msgpack(request, None)

    @router.put("/ragged/block/{path:path}")
    async def put_ragged_block(
        request: Request,
        path: str,
        block: NDBlock = Depends(parse_block_param),
        persist: bool = Query(True, description="Persist data to storage"),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["write:data"]),
    ):
        entry = await get_entry(
            path,
            ["write:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.ragged},
            getattr(request.app.state, "access_policy", None),
        )
        if not hasattr(entry, "write_block"):
            raise HTTPException(
                status_code=HTTP_405_METHOD_NOT_ALLOWED,
                detail="This node cannot accept blocks of ragged array data.",
            )

        media_type, deserializer = body_deserializer(
            request, "ragged", deserialization_registry
        )

        body = await request.body()
        await ensure_awaitable(
            entry.write_block, block, media_type, deserializer, entry, body, persist
        )

        return json_or_msgpack(request, None)

    @router.patch("/ragged/full/{path:path}")
    async def patch_ragged_full(
        request: Request,
        path: str,
        shape=Depends(shape_param),
        offset=Depends(offset_param),
        extend: bool = Query(
            False, description="Extend the array shape to fit the new data"
        ),
        persist: bool = Query(True, description="Persist data to storage"),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["write:data"]),
    ):
        if extend and not persist:
            msg = (
                "Cannot PATCH a ragged array with both parameters"
                " extend=True and persist=False."
                " To extend the array, you must persist the changes."
                " To skip persisting the changes, you must not extend the array."
            )
            raise HTTPException(status_code=HTTP_400_BAD_REQUEST, detail=msg)

        entry = await get_entry(
            path,
            ["write:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.ragged},
            getattr(request.app.state, "access_policy", None),
        )
        if not hasattr(entry, "patch"):
            raise HTTPException(
                status_code=HTTP_405_METHOD_NOT_ALLOWED,
                detail="This node does not support patching ragged array data.",
            )

        body = await request.body()
        media_type, deserializer = body_deserializer(
            request, "ragged", deserialization_registry
        )
        structure = await ensure_awaitable(
            entry.patch,
            shape,
            offset,
            extend,
            media_type,
            deserializer,
            entry,
            body,
            persist,
        )
        return json_or_msgpack(request, structure)

    @router.get(
        "/table/partition/{path:path}",
        response_model=schemas.Response,
        name="table partition",
    )
    async def get_table_partition(
        path: str,
        request: Request,
        partition: int,
        column: list[str] | None = Query(None, min_length=1),
        field: list[str] | None = Query(None, min_length=1, deprecated=True),
        format: str | None = None,
        filename: str | None = None,
        settings: Settings = Depends(get_settings),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["read:data"]),
    ):
        """
        Fetch a partition (continuous block of rows) from a DataFrame [GET route].
        """
        entry = await get_entry(
            path,
            ["read:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.table},
            getattr(request.app.state, "access_policy", None),
        )
        if (field is not None) and (column is not None):
            redundant_field_and_column = " ".join(
                (
                    "Cannot accept both 'column' and 'field' query parameters",
                    "in the same /table/partition request.",
                    "Include these query values using only the 'column' parameter.",
                )
            )
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST, detail=redundant_field_and_column
            )
        elif field is not None:
            field_is_deprecated = " ".join(
                (
                    "Query parameter 'field' is deprecated for the /table/partition route.",
                    "Instead use the query parameter 'column'.",
                )
            )
            warnings.warn(field_is_deprecated, DeprecationWarning)
        return await table_partition(
            request=request,
            partition=partition,
            entry=entry,
            column=(column or field),
            format=format,
            filename=filename,
            settings=settings,
        )

    @router.post(
        "/table/partition/{path:path}",
        response_model=schemas.Response,
        name="table partition",
    )
    async def post_table_partition(
        path: str,
        request: Request,
        partition: int,
        column: list[str] | None = Body(None, min_length=1),
        format: str | None = None,
        filename: str | None = None,
        settings: Settings = Depends(get_settings),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["read:data"]),
    ):
        """
        Fetch a partition (continuous block of rows) from a DataFrame [POST route].
        """
        entry = await get_entry(
            path,
            ["read:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.table},
            getattr(request.app.state, "access_policy", None),
        )
        return await table_partition(
            request=request,
            partition=partition,
            entry=entry,
            column=column,
            format=format,
            filename=filename,
            settings=settings,
        )

    async def table_partition(
        request: Request,
        partition: int,
        entry: AnyAdapter,
        column: list[str] | None,
        format: str | None,
        filename: str | None,
        settings: Settings,
    ):
        """
        Fetch a partition (continuous block of rows) from a DataFrame.
        """
        try:
            # The singular/plural mismatch here of "fields" and "field" is
            # due to the ?field=A&field=B&field=C... encodes in a URL.
            with record_timing(request.state.metrics, "read"):
                df = await ensure_awaitable(entry.read_partition, partition, column)
        except IndexError:
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST, detail="Partition out of range"
            )
        except KeyError as err:
            (key,) = err.args
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST, detail=f"No such field {key}."
            )
        if df.memory_usage().sum() > settings.response_bytesize_limit:
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST,
                detail=(
                    f"Response would exceed {settings.response_bytesize_limit}. "
                    "Select a subset of the columns ('?field=...') to "
                    "request a smaller chunks."
                ),
            )
        try:
            with record_timing(request.state.metrics, "pack"):
                return await construct_data_response(
                    StructureFamily.table,
                    serialization_registry,
                    df,
                    entry.metadata(),
                    request,
                    format,
                    specs=getattr(entry, "specs", []),
                    expires=getattr(entry, "content_stale_at", None),
                    filename=filename,
                )
        except UnsupportedMediaTypes as err:
            raise HTTPException(status_code=HTTP_406_NOT_ACCEPTABLE, detail=err.args[0])

    @router.get(
        "/table/full/{path:path}",
        response_model=schemas.Response,
        name="full 'table' data",
    )
    async def get_table_full(
        request: Request,
        path: str,
        column: list[str] | None = Query(None, min_length=1),
        format: str | None = None,
        filename: str | None = None,
        settings: Settings = Depends(get_settings),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["read:data"]),
    ):
        """
        Fetch the data for the given table [GET route].
        """
        entry = await get_entry(
            path,
            ["read:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.table},
            getattr(request.app.state, "access_policy", None),
        )
        return await table_full(
            request=request,
            entry=entry,
            column=column,
            format=format,
            filename=filename,
            settings=settings,
        )

    @router.post(
        "/table/full/{path:path}",
        response_model=schemas.Response,
        name="full 'table' data",
    )
    async def post_table_full(
        request: Request,
        path: str,
        column: list[str] | None = Body(None, min_length=1),
        format: str | None = None,
        filename: str | None = None,
        settings: Settings = Depends(get_settings),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["read:data"]),
    ):
        """
        Fetch the data for the given table [POST route].
        """
        entry = await get_entry(
            path,
            ["read:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.table},
            getattr(request.app.state, "access_policy", None),
        )
        return await table_full(
            request=request,
            entry=entry,
            column=column,
            format=format,
            filename=filename,
            settings=settings,
        )

    async def table_full(
        request: Request,
        entry: AnyAdapter,
        column: list[str] | None,
        format: str | None,
        filename: str | None,
        settings: Settings,
    ):
        """
        Fetch the data for the given table.
        """
        try:
            with record_timing(request.state.metrics, "read"):
                data = await ensure_awaitable(entry.read, column)
        except KeyError as err:
            (key,) = err.args
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST, detail=f"No such field {key}."
            )
        if data.memory_usage().sum() > settings.response_bytesize_limit:
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST,
                detail=(
                    f"Response would exceed {settings.response_bytesize_limit}. "
                    "Select a subset of the columns to "
                    "request a smaller chunks."
                ),
            )
        try:
            with record_timing(request.state.metrics, "pack"):
                return await construct_data_response(
                    entry.structure_family,
                    serialization_registry,
                    data,
                    entry.metadata(),
                    request,
                    format,
                    specs=getattr(entry, "specs", []),
                    expires=getattr(entry, "content_stale_at", None),
                    filename=filename,
                    filter_for_access=None,
                )
        except UnsupportedMediaTypes as err:
            raise HTTPException(status_code=HTTP_406_NOT_ACCEPTABLE, detail=err.args[0])

    @router.get(
        "/container/full/{path:path}",
        response_model=schemas.Response,
        name="full 'container' metadata and data",
    )
    async def get_container_full(
        request: Request,
        path: str,
        principal: Principal | None = Depends(get_current_principal),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        field: list[str] | None = Query(None, min_length=1),
        format: str | None = None,
        filename: str | None = None,
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        _=Security(check_scopes, scopes=["read:data"]),
    ):
        """
        Fetch the data for the given container via a GET request.
        """
        entry = await get_entry(
            path,
            ["read:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.container},
            getattr(request.app.state, "access_policy", None),
        )
        return await container_full(
            request=request,
            entry=entry,
            principal=principal,
            authn_access_tags=authn_access_tags,
            authn_scopes=authn_scopes,
            field=field,
            format=format,
            filename=filename,
        )

    @router.post(
        "/container/full/{path:path}",
        response_model=schemas.Response,
        name="full 'container' metadata and data",
    )
    async def post_container_full(
        request: Request,
        path: str,
        principal: Principal | None = Depends(get_current_principal),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        field: list[str] | None = Body(None, min_length=1),
        format: str | None = None,
        filename: str | None = None,
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        _=Security(check_scopes, scopes=["read:data"]),
    ):
        """
        Fetch the data for the given container via a POST request.
        """
        entry = await get_entry(
            path,
            ["read:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.container},
            getattr(request.app.state, "access_policy", None),
        )
        return await container_full(
            request=request,
            entry=entry,
            principal=principal,
            authn_access_tags=authn_access_tags,
            authn_scopes=authn_scopes,
            field=field,
            format=format,
            filename=filename,
        )

    async def container_full(
        request: Request,
        entry,
        principal: Principal | None,
        authn_access_tags: AccessTags | None,
        authn_scopes: Scopes,
        field: list[str] | None,
        format: str | None,
        filename: str | None,
    ):
        """
        Fetch the data for the given container.
        """
        try:
            with record_timing(request.state.metrics, "read"):
                data = await ensure_awaitable(entry.read, fields=field)
        except KeyError as err:
            (key,) = err.args
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST, detail=f"No such field {key}."
            )
        curried_filter = partial(
            filter_for_access,
            access_policy=request.app.state.access_policy,
            principal=principal,
            authn_access_tags=authn_access_tags,
            authn_scopes=authn_scopes,
            scopes=["read:data"],
            metrics=request.state.metrics,
        )
        # TODO Walk node to determine size before handing off to serializer.
        try:
            with record_timing(request.state.metrics, "pack"):
                return await construct_data_response(
                    entry.structure_family,
                    serialization_registry,
                    data,
                    entry.metadata(),
                    request,
                    format,
                    specs=getattr(entry, "specs", []),
                    expires=getattr(entry, "content_stale_at", None),
                    filename=filename,
                    filter_for_access=curried_filter,
                )
        except UnsupportedMediaTypes as err:
            raise HTTPException(status_code=HTTP_406_NOT_ACCEPTABLE, detail=err.args[0])

    @router.get(
        "/node/full/{path:path}",
        response_model=schemas.Response,
        name="full 'container' or 'table'",
        deprecated=True,
    )
    async def node_full(
        request: Request,
        path: str,
        principal: Principal | None = Depends(get_current_principal),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        field: list[str] | None = Query(None, min_length=1),
        format: str | None = None,
        filename: str | None = None,
        settings: Settings = Depends(get_settings),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        _=Security(check_scopes, scopes=["read:data"]),
    ):
        """
        Fetch the data below the given node.
        """
        entry = await get_entry(
            path,
            ["read:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.table, StructureFamily.container},
            getattr(request.app.state, "access_policy", None),
        )
        try:
            with record_timing(request.state.metrics, "read"):
                data = await ensure_awaitable(entry.read, field)
        except KeyError as err:
            (key,) = err.args
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST, detail=f"No such field {key}."
            )
        if (entry.structure_family == StructureFamily.table) and (
            data.memory_usage().sum() > settings.response_bytesize_limit
        ):
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST,
                detail=(
                    f"Response would exceed {settings.response_bytesize_limit}. "
                    "Select a subset of the columns ('?field=...') to "
                    "request a smaller chunks."
                ),
            )
        if entry.structure_family == StructureFamily.container:
            curried_filter = partial(
                filter_for_access,
                access_policy=request.app.state.access_policy,
                principal=principal,
                authn_access_tags=authn_access_tags,
                authn_scopes=authn_scopes,
                scopes=["read:data"],
                metrics=request.state.metrics,
            )
        else:
            curried_filter = None
            # TODO Walk node to determine size before handing off to serializer.
        try:
            with record_timing(request.state.metrics, "pack"):
                return await construct_data_response(
                    entry.structure_family,
                    serialization_registry,
                    data,
                    entry.metadata(),
                    request,
                    format,
                    specs=getattr(entry, "specs", []),
                    expires=getattr(entry, "content_stale_at", None),
                    filename=filename,
                    filter_for_access=curried_filter,
                )
        except UnsupportedMediaTypes as err:
            raise HTTPException(status_code=HTTP_406_NOT_ACCEPTABLE, detail=err.args[0])

    @router.get(
        "/awkward/buffers/{path:path}",
        response_model=schemas.Response,
        name="AwkwardArray buffers",
    )
    async def get_awkward_buffers(
        request: Request,
        path: str,
        form_key: list[str] | None = Query(None, min_length=1),
        format: str | None = None,
        filename: str | None = None,
        settings: Settings = Depends(get_settings),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["read:data"]),
    ):
        """
        Fetch a slice of AwkwardArray data.

        Note that there is a POST route on this same path with equivalent functionality.
        HTTP caches tends to engage with GET but not POST, so that GET route may be
        preferred for that reason. However, HTTP clients, servers, and proxies
        typically impose a length limit on URLs. (The HTTP spec does not specify
        one, but this is a pragmatic measure.) For requests with large numbers of
        form_key parameters, POST may be the only option.
        """
        entry = await get_entry(
            path,
            ["read:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.awkward},
            getattr(request.app.state, "access_policy", None),
        )
        return await _awkward_buffers(
            request=request,
            entry=entry,
            form_key=form_key,
            format=format,
            filename=filename,
            settings=settings,
        )

    @router.post(
        "/awkward/buffers/{path:path}",
        response_model=schemas.Response,
        name="AwkwardArray buffers",
    )
    async def post_awkward_buffers(
        request: Request,
        path: str,
        body: list[str],
        format: str | None = None,
        filename: str | None = None,
        settings: Settings = Depends(get_settings),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["read:data"]),
    ):
        """
        Fetch a slice of AwkwardArray data.

        Note that there is a GET route on this same path with equivalent functionality.
        HTTP caches tends to engage with GET but not POST, so that GET route may be
        preferred for that reason. However, HTTP clients, servers, and proxies
        typically impose a length limit on URLs. (The HTTP spec does not specify
        one, but this is a pragmatic measure.) For requests with large numbers of
        form_key parameters, POST may be the only option.
        """
        entry = await get_entry(
            path,
            ["read:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.awkward},
            getattr(request.app.state, "access_policy", None),
        )
        return await _awkward_buffers(
            request=request,
            entry=entry,
            form_key=body,
            format=format,
            filename=filename,
            settings=settings,
        )

    async def _awkward_buffers(
        request: Request,
        entry,
        form_key: list[str] | None,
        format: str | None,
        filename: str | None,
        settings: Settings,
    ):
        structure_family = entry.structure_family
        structure = entry.structure()
        with record_timing(request.state.metrics, "read"):
            # The plural vs. singular mismatch is due to the way query parameters
            # are given as ?form_key=A&form_key=B&form_key=C.
            container = await ensure_awaitable(entry.read_buffers, form_key)
        if (
            sum(len(buffer) for buffer in container.values())
            > settings.response_bytesize_limit
        ):
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST,
                detail=(
                    f"Response would exceed {settings.response_bytesize_limit}. "
                    "Use slicing ('?slice=...') to request smaller chunks."
                ),
            )
        components = (structure.form, structure.length, container)
        try:
            with record_timing(request.state.metrics, "pack"):
                return await construct_data_response(
                    structure_family,
                    serialization_registry,
                    components,
                    entry.metadata(),
                    request,
                    format,
                    specs=getattr(entry, "specs", []),
                    expires=getattr(entry, "content_stale_at", None),
                    filename=filename,
                )
        except UnsupportedMediaTypes as err:
            raise HTTPException(status_code=HTTP_406_NOT_ACCEPTABLE, detail=err.args[0])

    @router.get(
        "/awkward/full/{path:path}",
        response_model=schemas.Response,
        name="Full AwkwardArray",
    )
    async def awkward_full(
        request: Request,
        path: str,
        format: str | None = None,
        filename: str | None = None,
        settings: Settings = Depends(get_settings),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["read:data"]),
    ):
        """
        Fetch a slice of AwkwardArray data.
        """
        entry = await get_entry(
            path,
            ["read:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.awkward},
            getattr(request.app.state, "access_policy", None),
        )
        structure_family = entry.structure_family
        # Deferred import because this is not a required dependency of the server
        # for some use cases.
        import awkward

        with record_timing(request.state.metrics, "read"):
            array = await ensure_awaitable(entry.read)

        require_within_bytesize_limit(array.nbytes, settings)
        try:
            components = awkward.to_buffers(array)
            with record_timing(request.state.metrics, "pack"):
                return await construct_data_response(
                    structure_family,
                    serialization_registry,
                    components,
                    entry.metadata(),
                    request,
                    format,
                    specs=getattr(entry, "specs", []),
                    expires=getattr(entry, "content_stale_at", None),
                    filename=filename,
                )
        except UnsupportedMediaTypes as err:
            raise HTTPException(status_code=HTTP_406_NOT_ACCEPTABLE, detail=err.args[0])

    @router.post("/metadata/{path:path}", response_model=schemas.PostMetadataResponse)
    async def post_metadata(
        request: Request,
        path: str,
        body: schemas.PostMetadataRequest,
        settings: Settings = Depends(get_settings),
        principal: Principal | None = Depends(get_current_principal),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        _=Security(check_scopes, scopes=["write:metadata", "create:node"]),
    ):
        entry = await get_entry(
            path,
            ["write:metadata", "create:node"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            None,
            getattr(request.app.state, "access_policy", None),
        )
        for data_source in body.data_sources:
            if data_source.assets:
                raise HTTPException(
                    status_code=HTTP_400_BAD_REQUEST,
                    detail=(
                        "Externally-managed assets cannot be registered using "
                        "POST /metadata/{path}. Use POST /register/{path} instead."
                    ),
                )
        if body.data_sources and not getattr(entry, "writable", False):
            raise HTTPException(
                status_code=HTTP_405_METHOD_NOT_ALLOWED,
                detail=f"Data cannot be written at the path {path}",
            )
        return await _create_node(
            request=request,
            path=path,
            body=body,
            settings=settings,
            entry=entry,
            principal=principal,
            authn_access_tags=authn_access_tags,
            authn_scopes=authn_scopes,
        )

    @router.post("/register/{path:path}", response_model=schemas.PostMetadataResponse)
    async def post_register(
        request: Request,
        path: str,
        body: schemas.PostMetadataRequest,
        settings: Settings = Depends(get_settings),
        principal: Principal | None = Depends(get_current_principal),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        _=Security(check_scopes, scopes=["write:metadata", "create:node", "register"]),
    ):
        entry = await get_entry(
            path,
            ["write:metadata", "create:node", "register"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            None,
            getattr(request.app.state, "access_policy", None),
        )
        return await _create_node(
            request=request,
            path=path,
            body=body,
            settings=settings,
            entry=entry,
            principal=principal,
            authn_access_tags=authn_access_tags,
            authn_scopes=authn_scopes,
        )

    async def _create_node(
        request: Request,
        path: str,
        body: schemas.PostMetadataRequest,
        settings: Settings,
        entry,
        principal: Principal | None,
        authn_access_tags: AccessTags | None,
        authn_scopes: Scopes,
    ):
        metadata, structure_family, specs, access_tags = (
            body.metadata,
            body.structure_family,
            body.specs,
            normalize_access_tags(body.access_tags)
            if body.access_tags is not None
            else None,
        )
        # BACK-COMPAT: a client older than v0.2.19 spells this `access_blob`.
        # Remove with the helpers in _backcompat.py.
        if legacy_access_blob(body) is not None:
            try:
                access_tags = access_tags_from_request(body)
            except ValueError as e:
                raise legacy_access_blob_error(e)
        if structure_family == StructureFamily.container:
            structure = None
        else:
            if len(body.data_sources) != 1:
                raise NotImplementedError
            structure = body.data_sources[0].structure

        key = body.id or entry.context.key_maker()
        metadata_modified, metadata = await validate_specs(
            specs=specs,
            metadata=metadata,
            entry=None,  # the node doesn't exist yet
            structure_family=structure_family,
            structure=structure,
            settings=settings,
        )

        if request.app.state.access_policy is not None and hasattr(
            request.app.state.access_policy, "init_node"
        ):
            try:
                (
                    access_tags_modified,
                    access_tags,
                ) = await request.app.state.access_policy.init_node(
                    principal, authn_access_tags, authn_scopes, access_tags=access_tags
                )
                access_tags = ApprovedAccessTags(access_tags)
            except ValueError as e:
                raise HTTPException(
                    status_code=HTTP_403_FORBIDDEN,
                    detail=f"Access policy rejects the provided access tags.\n{e}",
                )
        else:
            access_tags_modified = access_tags != normalize_access_tags()
            access_tags = normalize_access_tags()

        node = await entry.create_node(
            metadata=body.metadata,
            structure_family=body.structure_family,
            key=key,
            specs=body.specs,
            data_sources=body.data_sources,
            access_tags=access_tags,
        )
        links = links_for_node(
            structure_family,
            structure,
            get_base_url(request),
            "/".join(
                quote(part, safe="")
                for part in [*path.strip("/").split("/"), node.key]
                if part
            ),
        )
        data_sources_dump = [
            ds.model_dump() for ds in await node.data_sources(include_assets=True)
        ]
        strip_asset_fields_for_client(
            data_sources_dump, parse_python_tiled_client_version(request)
        )
        response_data = {
            "id": node.key,
            "links": links,
            "data_sources": data_sources_dump,
        }
        if metadata_modified:
            response_data["metadata"] = metadata
        if access_tags_modified:
            response_data["access_tags"] = (
                sorted(access_tags) if access_tags is not None else None
            )

        # NOTE: Back-compatibility for clients older than v0.2.19
        return json_or_msgpack(
            request, _write_response_backcompat(request, response_data)
        )

    @router.put("/data_source/{path:path}")
    async def put_data_source(
        request: Request,
        path: str,
        body: schemas.PutDataSourceRequest,
        settings: Settings = Depends(get_settings),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        patch_shape: tuple[int, ...] | None = Depends(patch_shape_param),
        patch_offset: tuple[int, ...] | None = Depends(patch_offset_param),
        _=Security(check_scopes, scopes=["write:metadata", "register"]),
    ):
        entry = await get_entry(
            path,
            ["write:metadata", "register"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            None,
            getattr(request.app.state, "access_policy", None),
        )
        patch_params = {
            "shape": patch_shape,
            "offset": patch_offset,
        }
        if all(value is None for value in patch_params.values()):
            patch = None
        elif all(value is not None for value in patch_params.values()):
            patch = ArrayPatch(**patch_params)
        else:
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST,
                detail=(
                    "The query parameters patch_shape and patch_offset"
                    "go together; either all or none must be specified."
                ),
            )
        await entry.put_data_source(data_source=body.data_source, patch=patch)

    @router.delete("/metadata/{path:path}")
    async def delete(
        request: Request,
        path: str,
        recursive: bool | None = Query(
            False, description="Delete children recursively"
        ),
        external_only: bool | None = Query(
            True,
            description=(
                "Delete the node, but only if this would not "
                "affect any internally-managed data sources"
            ),
        ),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["delete:node", "delete:revision"]),
    ):
        entry = await get_entry(
            path,
            ["delete:node", "delete:revision"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            None,
            getattr(request.app.state, "access_policy", None),
        )
        if hasattr(entry, "delete"):
            await entry.delete(recursive=recursive, external_only=external_only)
        else:
            raise HTTPException(
                status_code=HTTP_405_METHOD_NOT_ALLOWED,
                detail="This node does not support deletion.",
            )
        return json_or_msgpack(request, None)

    @router.put("/array/full/{path:path}")
    async def put_array_full(
        request: Request,
        path: str,
        persist: bool = Query(True, description="Persist data to storage"),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["write:data"]),
    ):
        entry = await get_entry(
            path,
            ["write:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.array, StructureFamily.sparse},
            getattr(request.app.state, "access_policy", None),
        )
        body = await request.body()
        if not hasattr(entry, "write"):
            raise HTTPException(
                status_code=HTTP_405_METHOD_NOT_ALLOWED,
                detail="This node cannot accept array data.",
            )
        if entry.structure_family not in ("array", "sparse"):
            raise NotImplementedError(entry.structure_family)
        media_type, deserializer = body_deserializer(
            request, entry.structure_family, deserialization_registry
        )
        await ensure_awaitable(
            entry.write, media_type, deserializer, entry, body, persist
        )
        return json_or_msgpack(request, None)

    @router.put("/array/block/{path:path}")
    async def put_array_block(
        request: Request,
        path: str,
        block: NDBlock = Depends(parse_block_param),
        persist: bool = Query(True, description="Persist data to storage"),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["write:data"]),
    ):
        entry = await get_entry(
            path,
            ["write:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.array, StructureFamily.sparse},
            getattr(request.app.state, "access_policy", None),
        )
        if not hasattr(entry, "write_block"):
            raise HTTPException(
                status_code=HTTP_405_METHOD_NOT_ALLOWED,
                detail="This node cannot accept array data.",
            )

        body = await request.body()
        media_type, deserializer = body_deserializer(
            request, entry.structure_family, deserialization_registry
        )
        await ensure_awaitable(
            entry.write_block, block, media_type, deserializer, entry, body, persist
        )
        return json_or_msgpack(request, None)

    @router.patch("/array/full/{path:path}")
    async def patch_array_full(
        request: Request,
        path: str,
        offset=Depends(offset_param),
        shape=Depends(shape_param),
        extend: bool = False,
        persist: bool = Query(True, description="Persist data to storage"),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["write:data"]),
    ):
        if extend and not persist:
            bad_args_message = (
                "Cannot PATCH an array with both parameters"
                " extend=True and persist=False."
                " To extend the array, you must persist the changes."
                " To skip persisting the changes, you must not extend the array."
            )
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST,
                detail=bad_args_message,
            )
        entry = await get_entry(
            path,
            ["write:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.array},
            getattr(request.app.state, "access_policy", None),
        )
        if not hasattr(entry, "patch"):
            raise HTTPException(
                status_code=HTTP_405_METHOD_NOT_ALLOWED,
                detail="This node cannot accept array data.",
            )

        body = await request.body()
        media_type, deserializer = body_deserializer(
            request, "array", deserialization_registry
        )
        structure = await ensure_awaitable(
            entry.patch,
            shape,
            offset,
            extend,
            media_type,
            deserializer,
            entry,
            body,
            persist,
        )
        return json_or_msgpack(request, structure)

    @router.put("/table/full/{path:path}")
    @router.put("/node/full/{path:path}", deprecated=True)
    async def put_node_full(
        request: Request,
        path: str,
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["write:data"]),
    ):
        entry = await get_entry(
            path,
            ["write:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.table},
            getattr(request.app.state, "access_policy", None),
        )
        if not hasattr(entry, "write"):
            raise HTTPException(
                status_code=HTTP_405_METHOD_NOT_ALLOWED,
                detail="This node does not support writing.",
            )
        body = await request.body()
        media_type, deserializer = body_deserializer(
            request, StructureFamily.table, deserialization_registry
        )
        await ensure_awaitable(entry.write, media_type, deserializer, entry, body)
        return json_or_msgpack(request, None)

    @router.put("/table/partition/{path:path}")
    async def put_table_partition(
        partition: int,
        path: str,
        request: Request,
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["write:data"]),
    ):
        entry = await get_entry(
            path,
            ["write:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            None,
            getattr(request.app.state, "access_policy", None),
        )
        if not hasattr(entry, "write_partition"):
            raise HTTPException(
                status_code=HTTP_405_METHOD_NOT_ALLOWED,
                detail="This node does not supporting writing a partition.",
            )
        body = await request.body()
        media_type, deserializer = body_deserializer(
            request, StructureFamily.table, deserialization_registry
        )
        await ensure_awaitable(
            entry.write_partition, media_type, deserializer, entry, body, partition
        )
        return json_or_msgpack(request, None)

    @router.patch("/table/partition/{path:path}")
    async def patch_table_partition(
        partition: int,
        path: str,
        request: Request,
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["write:data"]),
    ):
        entry = await get_entry(
            path,
            ["write:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            None,
            getattr(request.app.state, "access_policy", None),
        )
        if not hasattr(entry, "append_partition"):
            raise HTTPException(
                status_code=HTTP_405_METHOD_NOT_ALLOWED,
                detail="This node does not support appending to a partition.",
            )
        body = await request.body()
        media_type, deserializer = body_deserializer(
            request, StructureFamily.table, deserialization_registry
        )
        await ensure_awaitable(
            entry.append_partition, media_type, deserializer, entry, body, partition
        )
        return json_or_msgpack(request, None)

    @router.put("/awkward/full/{path:path}")
    async def put_awkward_full(
        request: Request,
        path: str,
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["write:data"]),
    ):
        entry = await get_entry(
            path,
            ["write:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            {StructureFamily.awkward},
            getattr(request.app.state, "access_policy", None),
        )
        body = await request.body()
        if not hasattr(entry, "write"):
            raise HTTPException(
                status_code=HTTP_405_METHOD_NOT_ALLOWED,
                detail="This node cannot be written to.",
            )
        media_type, deserializer = body_deserializer(
            request, StructureFamily.awkward, deserialization_registry
        )
        structure = entry.structure()
        # The body comes from the client, and its keys are used as file names.
        # Accept only the buffers that the form of this node names.
        expected_keys = set(structure.awkward_form.expected_from_buffers())
        if media_type == "application/zip":
            # The names are checked before any member is decompressed.
            require_expected_buffers(zipped_buffer_names(body), expected_keys)
        data = await ensure_awaitable(
            deserializer, body, structure.form, structure.length
        )
        require_expected_buffers(data, expected_keys)
        await ensure_awaitable(entry.write, data)
        return json_or_msgpack(request, None)


    @router.patch("/metadata/{path:path}", response_model=schemas.PatchMetadataResponse)
    async def patch_metadata(
        request: Request,
        path: str,
        body: schemas.PatchMetadataRequest,
        settings: Settings = Depends(get_settings),
        principal: Principal | None = Depends(get_current_principal),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        drop_revision: bool = False,
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        _=Security(check_scopes, scopes=["write:metadata"]),
    ):
        # A concurrent update can invalidate the version loaded by get_entry().
        # Retry a bounded number of times, reloading the node and reapplying the
        # original patch on each attempt.
        max_attempts = 3

        for attempt in range(max_attempts):
            entry = await get_entry(
                path,
                ["write:metadata"],
                principal,
                authn_access_tags,
                authn_scopes,
                root_tree,
                session_state,
                request.state.metrics,
                None,
                getattr(request.app.state, "access_policy", None),
            )

            if not hasattr(entry, "replace_metadata"):
                raise HTTPException(
                    status_code=HTTP_405_METHOD_NOT_ALLOWED,
                    detail="This node does not support update of metadata.",
                )

            # Recalculate the patch against the freshly loaded node.
            # Do not move this processing outside the retry loop: doing so would
            # reuse stale metadata/specs/access tags after a concurrent update.
            if body.content_type == patch_mimetypes.JSON_PATCH:
                metadata = apply_json_patch(entry.metadata(), (body.metadata or []))
                specs = apply_json_patch((entry.specs or []), (body.specs or []))

                # Patch against the same deterministic (sorted) list that the
                # server serves, so that index-based patch operations are stable.
                access_tags = apply_json_patch(
                    sorted(entry.access_tags), (body.access_tags or [])
                )

            elif body.content_type == patch_mimetypes.MERGE_PATCH:
                metadata = apply_merge_patch(entry.metadata(), (body.metadata or {}))

                # body.specs = [] clears specs, as per JSON Merge Patch.
                # body.specs = None means "no modifications".
                current_specs = entry.specs or []
                target_specs = current_specs if body.specs is None else body.specs
                specs = apply_merge_patch(current_specs, target_specs)

                # sorted() makes a mutable copy, protecting the in-memory node
                # from in-place modification by json_merge_patch.
                access_tags = apply_merge_patch(
                    sorted(entry.access_tags), (body.access_tags or [])
                )

            else:
                raise HTTPException(
                    status_code=HTTP_406_NOT_ACCEPTABLE,
                    detail=f"valid content types: {', '.join(patch_mimetypes)}",
                )

            # A patch is unconstrained by the request schema, so validate that it
            # produced a flat list of tag names, and normalize to AccessTags.
            if isinstance(access_tags, list) and all(
                isinstance(tag, str) for tag in access_tags
            ):
                access_tags = normalize_access_tags(access_tags)
            else:
                raise HTTPException(
                    status_code=HTTP_422_UNPROCESSABLE_CONTENT,
                    detail="access_tags patch must produce a list of strings",
                )

            # BACK-COMPAT: clients older than v0.2.19 patch an access_blob dict
            # rather than a tag list, so apply their patch in that original shape.
            # Remove this handling with the helpers in _backcompat.py.
            if legacy_access_blob(body) is not None:
                try:
                    access_tags = access_tags_from_patch_request(
                        body,
                        entry.access_tags,
                        apply_json_patch
                        if body.content_type == patch_mimetypes.JSON_PATCH
                        else apply_merge_patch,
                    )
                except ValueError as e:
                    raise legacy_access_blob_error(e)

            # Manually validate limits that bypass Pydantic validation via patch.
            if len(specs) > schemas.MAX_ALLOWED_SPECS:
                raise HTTPException(
                    status_code=HTTP_422_UNPROCESSABLE_CONTENT,
                    detail=f"Update cannot result in more than {schemas.MAX_ALLOWED_SPECS} specs",
                )

            if len(specs) != len(set(specs)):
                raise HTTPException(
                    status_code=HTTP_422_UNPROCESSABLE_CONTENT,
                    detail="Update cannot result in non-unique specs",
                )

            metadata_modified, metadata = await validate_specs(
                specs=specs,
                metadata=metadata,
                entry=entry,
                settings=settings,
            )

            if (policy := request.app.state.access_policy) and hasattr(
                policy, "modify_node"
            ):
                try:
                    (access_tags_modified, access_tags) = await policy.modify_node(
                        entry, principal, authn_access_tags, authn_scopes, access_tags
                    )
                    access_tags = ApprovedAccessTags(access_tags)
                except ValueError as e:
                    raise HTTPException(
                        status_code=HTTP_403_FORBIDDEN,
                        detail=f"Access policy rejects the provided access tags.\n{e}",
                    )
            else:
                # Cannot modify access tags if there is no access policy.
                access_tags_modified = access_tags != entry.access_tags
                access_tags = entry.access_tags

            try:
                await entry.replace_metadata(
                    metadata=metadata,
                    specs=specs,
                    access_tags=access_tags,
                    drop_revision=drop_revision,
                )

                # The update succeeded. All response variables now correspond
                # to the state used by this successful attempt.
                break

            except ConcurrentModificationError:
                # The database version no longer matches the version we loaded.
                # Retry with fresh state, unless the retry budget is exhausted.
                if attempt == max_attempts - 1:
                    raise HTTPException(
                        status_code=409,
                        detail="Node was modified concurrently. Please retry.",
                    )

        response_data = {"id": entry.node.key}

        if metadata_modified:
            response_data["metadata"] = metadata

        if access_tags_modified:
            response_data["access_tags"] = (
                sorted(access_tags) if access_tags is not None else None
            )

        # NOTE: Back-compatibility for clients older than v0.2.19.
        return json_or_msgpack(
            request, _write_response_backcompat(request, response_data)
        )


    @router.put("/metadata/{path:path}", response_model=schemas.PutMetadataResponse)
    async def put_metadata(
        request: Request,
        path: str,
        body: schemas.PutMetadataRequest,
        settings: Settings = Depends(get_settings),
        principal: Principal | None = Depends(get_current_principal),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        drop_revision: bool = False,
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        _=Security(check_scopes, scopes=["write:metadata"]),
    ):
        # Retry when another request modifies the node between our read and write.
        max_attempts = 3

        for attempt in range(max_attempts):
            # Fetch fresh state on every attempt.
            entry = await get_entry(
                path,
                ["write:metadata"],
                principal,
                authn_access_tags,
                authn_scopes,
                root_tree,
                session_state,
                request.state.metrics,
                None,
                getattr(request.app.state, "access_policy", None),
            )

            if not hasattr(entry, "replace_metadata"):
                raise HTTPException(
                    status_code=HTTP_405_METHOD_NOT_ALLOWED,
                    detail="This node does not support update of metadata.",
                )

            # Recalculate replacement values against the freshly loaded entry.
            # Fields omitted from the request retain their current values.
            metadata, specs, access_tags = (
                body.metadata if body.metadata is not None else entry.metadata(),
                body.specs if body.specs is not None else entry.specs,
                normalize_access_tags(body.access_tags)
                if body.access_tags is not None
                else entry.access_tags,
            )

            # BACK-COMPAT: a client older than v0.2.19 spells this `access_blob`.
            # Remove with the helpers in _backcompat.py.
            if legacy_access_blob(body) is not None:
                try:
                    access_tags = access_tags_from_request(body)
                except ValueError as e:
                    raise legacy_access_blob_error(e)

                if access_tags is None:
                    access_tags = entry.access_tags

            metadata_modified, metadata = await validate_specs(
                specs=specs,
                metadata=metadata,
                entry=entry,
                settings=settings,
            )

            if (policy := request.app.state.access_policy) and hasattr(
                policy, "modify_node"
            ):
                try:
                    (access_tags_modified, access_tags) = await policy.modify_node(
                        entry, principal, authn_access_tags, authn_scopes, access_tags
                    )
                    access_tags = ApprovedAccessTags(access_tags)
                except ValueError as e:
                    raise HTTPException(
                        status_code=HTTP_403_FORBIDDEN,
                        detail=f"Access policy rejects the provided access tags.\n{e}",
                    )
            else:
                # Cannot modify access tags if there is no access policy.
                access_tags_modified = access_tags != entry.access_tags
                access_tags = entry.access_tags

            try:
                await entry.replace_metadata(
                    metadata=metadata,
                    specs=specs,
                    access_tags=access_tags,
                    drop_revision=drop_revision,
                )

                # The replacement succeeded. Use this attempt's values
                # to construct the response.
                break

            except ConcurrentModificationError:
                # The node's version changed after we loaded it.
                # Retry with fresh state, or return HTTP 409 when exhausted.
                if attempt == max_attempts - 1:
                    raise HTTPException(
                        status_code=409,
                        detail="Node was modified concurrently. Please retry.",
                    )

        response_data = {"id": entry.node.key}

        if metadata_modified:
            response_data["metadata"] = metadata

        if access_tags_modified:
            response_data["access_tags"] = (
                sorted(access_tags) if access_tags is not None else None
            )

        # NOTE: Back-compatibility for clients older than v0.2.19.
        return json_or_msgpack(
            request, _write_response_backcompat(request, response_data)
        )


    @router.get("/revisions/{path:path}")
    async def get_revisions(
        request: Request,
        path: str,
        page: PaginationParams = Depends(),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["read:metadata"]),
    ):
        entry = await get_entry(
            path,
            ["read:metadata"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            None,
            getattr(request.app.state, "access_policy", None),
        )
        if not hasattr(entry, "revisions"):
            raise HTTPException(
                status_code=HTTP_405_METHOD_NOT_ALLOWED,
                detail="This node does not support revisions.",
            )

        base_url = get_base_url(request)
        resource = await construct_revisions_response(
            entry,
            base_url,
            "/revisions",
            path,
            page,
            resolve_media_type(request),
        )
        return json_or_msgpack(request, resource.model_dump())

    @router.delete("/revisions/{path:path}")
    async def delete_revision(
        request: Request,
        path: str,
        number: int,
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["delete:revision"]),
    ):
        entry = await get_entry(
            path,
            ["delete:revision"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            None,
            getattr(request.app.state, "access_policy", None),
        )
        if not hasattr(entry, "revisions"):
            raise HTTPException(
                status_code=HTTP_405_METHOD_NOT_ALLOWED,
                detail="This node does not support a del request for revisions.",
            )

        await entry.delete_revision(number)
        return json_or_msgpack(request, None)

    @router.get("/asset/bytes/{path:path}")
    async def get_asset(
        request: Request,
        path: str,
        id: int,
        relative_path: Path | None = None,
        settings: Settings = Depends(get_settings),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["read:data"]),
    ):
        entry = await get_entry(
            path,
            ["read:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            None,
            getattr(request.app.state, "access_policy", None),
        )  # TODO: Separate scope for assets?
        if not settings.expose_raw_assets:
            raise HTTPException(
                status_code=HTTP_403_FORBIDDEN,
                detail=(
                    "This Tiled server is configured not to allow "
                    "downloading raw assets."
                ),
            )
        if not hasattr(entry, "asset_by_id"):
            raise HTTPException(
                status_code=HTTP_405_METHOD_NOT_ALLOWED,
                detail="This node does not support downloading assets.",
            )

        asset = await entry.asset_by_id(id)
        if asset is None:
            raise HTTPException(
                status_code=HTTP_404_NOT_FOUND,
                detail=f"This node exists but it does not have an Asset with id {id}",
            )
        if asset.is_directory:
            if relative_path is None:
                raise HTTPException(
                    status_code=HTTP_400_BAD_REQUEST,
                    detail=(
                        "This asset is a directory. Must specify relative path, "
                        f"from manifest provided by /asset/manifest/...?id={id}"
                    ),
                )
            if relative_path.is_absolute():
                raise HTTPException(
                    status_code=HTTP_400_BAD_REQUEST,
                    detail="relative_path query parameter must be a *relative* path",
                )
        else:
            if relative_path is not None:
                raise HTTPException(
                    status_code=HTTP_400_BAD_REQUEST,
                    detail="This asset is not a directory. The relative_path query parameter must not be set.",
                )
        if not asset.data_uri.startswith("file:"):
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST,
                detail="Only download assets stored as file:// is currently supported.",
            )
        path = path_from_uri(asset.data_uri)
        if relative_path is not None:
            # The relative path comes from the request. Serve only files inside
            # the Asset's directory, after resolving ".." and symbolic links.
            try:
                full_path = await anyio.to_thread.run_sync(
                    contained_path, path, relative_path
                )
            except UnsafePath:
                raise HTTPException(
                    status_code=HTTP_400_BAD_REQUEST,
                    detail=(
                        "relative_path query parameter must name a file inside "
                        "of this asset's directory"
                    ),
                )
            filename = relative_path.name
        else:
            full_path = path
            filename = path.name
        try:
            stat_result = await anyio.to_thread.run_sync(os.stat, full_path)
        except (FileNotFoundError, NotADirectoryError):
            stat_result = None
        if stat_result is None or not stat.S_ISREG(stat_result.st_mode):
            raise HTTPException(
                status_code=HTTP_404_NOT_FOUND,
                detail="This asset has no such file.",
            )
        return FileResponse(
            full_path,
            stat_result=stat_result,
            headers={"Content-Disposition": f'attachment; filename="{filename}"'},
        )

    @router.get("/asset/manifest/{path:path}")
    async def get_asset_manifest(
        request: Request,
        path: str,
        id: int,
        settings: Settings = Depends(get_settings),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["read:data"]),
    ):
        if not settings.expose_raw_assets:
            raise HTTPException(
                status_code=HTTP_403_FORBIDDEN,
                detail="This Tiled server does not allow downloading raw assets.",
            )
        entry = await get_entry(
            path,
            ["read:data"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            None,
            getattr(request.app.state, "access_policy", None),
        )  # TODO: Separate scope for assets?
        if not hasattr(entry, "asset_by_id"):
            raise HTTPException(
                status_code=HTTP_405_METHOD_NOT_ALLOWED,
                detail="This node does not support downloading assets.",
            )

        asset = await entry.asset_by_id(id)
        if asset is None:
            raise HTTPException(
                status_code=HTTP_404_NOT_FOUND,
                detail=f"This node exists but it does not have an Asset with id {id}",
            )
        if not asset.is_directory:
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST,
                detail="This asset is not a directory. There is no manifest.",
            )
        if not asset.data_uri.startswith("file:"):
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST,
                detail="Only download assets stored as file:// is currently supported.",
            )
        path = path_from_uri(asset.data_uri)
        manifest = []
        # Walk the directory and any subdirectories. Aggregate a list of all the
        # files, given as paths relative to the directory root.
        for root, _directories, files in os.walk(path):
            manifest.extend(
                Path(root, file).relative_to(path).as_posix() for file in files
            )
        return json_or_msgpack(request, {"manifest": manifest})

    @router.delete(
        "/asset/{path:path}",
        summary="Dissociate an asset from a node and, if unreferenced, delete it",
    )
    async def delete_asset(
        request: Request,
        path: str,
        id: int,
        external_only: bool = Query(
            True,
            description=(
                "Dissociate the asset, but refuse to delete the underlying data "
                "if it is internally managed. Externally-managed assets are never deleted."
            ),
        ),
        settings: Settings = Depends(get_settings),
        principal: Principal | None = Depends(get_current_principal),
        root_tree=Depends(get_root_tree),
        session_state: dict = Depends(get_session_state),
        authn_access_tags: AccessTags | None = Depends(get_current_access_tags),
        authn_scopes: Scopes = Depends(get_current_scopes),
        _=Security(check_scopes, scopes=["delete:node"]),
    ):
        if not settings.expose_raw_assets:
            raise HTTPException(
                status_code=HTTP_403_FORBIDDEN,
                detail="This Tiled server does not allow deleting raw assets.",
            )
        entry = await get_entry(
            path,
            ["delete:node"],
            principal,
            authn_access_tags,
            authn_scopes,
            root_tree,
            session_state,
            request.state.metrics,
            None,
            getattr(request.app.state, "access_policy", None),
        )
        if not hasattr(entry, "delete_asset"):
            raise HTTPException(
                status_code=HTTP_405_METHOD_NOT_ALLOWED,
                detail="This node does not support deleting assets.",
            )
        result = await entry.delete_asset(id, external_only=external_only)
        if result is None:
            raise HTTPException(
                status_code=HTTP_404_NOT_FOUND,
                detail=f"This node exists but it does not have an Asset with id {id}",
            )
        return json_or_msgpack(request, result)

    async def validate_specs(
        specs: list[Spec],
        metadata: dict,
        entry: AnyAdapter | None = None,
        structure_family: StructureFamily | None = None,
        structure: dict | None = None,
        settings: Settings = Depends(get_settings),
    ):
        metadata_modified = False

        # Specs should be ordered from most specific/constrained to least.
        # Validate them in reverse order, with the least constrained spec first,
        # because it may do normalization that helps pass the more constrained one.
        # Known Issue:
        # When there is more than one spec, it's possible for the validator for
        # Spec 2 to make a modification that breaks the validation for Spec 1.
        # For now we leave it to the server maintainer to ensure that validators
        # won't step on each other in this way, but this may need revisiting.
        for spec in reversed(specs):
            if spec not in validation_registry:
                if settings.reject_undeclared_specs:
                    raise HTTPException(
                        status_code=HTTP_400_BAD_REQUEST,
                        detail=f"Unrecognized spec: {spec.name}",
                    )
            else:
                validator = validation_registry(spec)
                try:
                    result = await ensure_awaitable(
                        validator, spec, metadata, entry, structure_family, structure
                    )
                except ValidationError as e:
                    raise HTTPException(
                        status_code=HTTP_400_BAD_REQUEST,
                        detail=f"failed validation for the {spec.name} spec:\n{e}",
                    )
                if result is not None:
                    metadata_modified = True
                    metadata = result

        return metadata_modified, metadata

    return router


def get_metrics_router() -> APIRouter:
    from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

    router = APIRouter()

    @cache
    def prometheus_registry():
        """
        Configure prometheus_client.

        This is run the first time the /metrics endpoint is used. The enclosing scope of
        `get_metrics_router` would normally be created only once (during the app startup),
        so this function would also be run only once and the registry would be cached.
        """
        if os.environ.get("PROMETHEUS_MULTIPROC_DIR"):
            # The multiprocess configuration makes it compatible with gunicorn.
            # https://github.com/prometheus/client_python/#multiprocess-mode-eg-gunicorn
            from prometheus_client import CollectorRegistry
            from prometheus_client.multiprocess import MultiProcessCollector

            registry = CollectorRegistry()
            MultiProcessCollector(registry)  # This has a side effect.
        else:
            from prometheus_client import REGISTRY as registry

        return registry

    @router.get("/metrics")
    async def metrics(request: Request, _=Security(check_scopes, scopes=["metrics"])):
        """
        Prometheus metrics
        """

        request.state.endpoint = "metrics"
        data = generate_latest(prometheus_registry())
        return Response(data, headers={"Content-Type": CONTENT_TYPE_LATEST})

    return router


def _model_dump_backcompat(request: Request, response: schemas.Response) -> dict:
    """Adjust the outgoing response payload to match older client expectations.

    - Clients older than v0.2.4 crash on `properties` in data sources.
      Issue: https://github.com/bluesky/tiled/issues/1300
    - Clients older than v0.2.13 crash on `size` in assets, because their
      `tiled.structures.data_source.Asset` dataclass has no `size` field and
      `DataSource.from_json` unpacks kwargs directly.
    - Clients older than v0.2.19 expect `access_blob` rather than `access_tags`,
      and read it unconditionally (`tiled.client.base.BaseClient.metadata_copy`),
      so they raise KeyError without it.

    To be removed in a future release.
    """
    response_dict = response.model_dump()
    client_version = parse_python_tiled_client_version(request)
    if client_version is None:
        return response_dict
    data = response_dict.get("data") or []
    resources = data if isinstance(data, list) else [data]
    all_data_sources = [
        ds
        for resource in resources
        for ds in (resource.get("attributes", {}) or {}).get("data_sources") or []
    ]
    if client_version < packaging.version.parse("0.2.4"):
        for ds in all_data_sources:
            ds.pop("properties", None)
    strip_asset_fields_for_client(all_data_sources, client_version)
    if client_expects_access_blob(client_version):
        for resource in resources:
            attributes = resource.get("attributes") or {}
            if "access_tags" in attributes:
                attributes["access_blob"] = access_blob_from_access_tags(
                    attributes.pop("access_tags")
                )
    return response_dict


def _write_response_backcompat(request: Request, response_data: dict) -> dict:
    """Adjust a write endpoint's response payload to match older clients.

    The POST/PUT/PATCH metadata endpoints return a bare dict rather than a
    `schemas.Response`, so they cannot go through `_model_dump_backcompat`.

    To be removed in a future release.
    """
    if (
        client_expects_access_blob(parse_python_tiled_client_version(request))
        and "access_tags" in response_data
    ):
        response_data["access_blob"] = access_blob_from_access_tags(
            response_data.pop("access_tags")
        )
    return response_data
