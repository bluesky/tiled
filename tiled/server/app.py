import asyncio
import collections
import contextvars
import importlib.metadata
import logging
import os
import secrets
import sys
import warnings
from contextlib import asynccontextmanager
from functools import cache, partial
from html import escape
from pathlib import Path
from textwrap import dedent
from typing import Any

import anyio
import packaging.version
import yaml
from asgi_correlation_id import CorrelationIdMiddleware, correlation_id
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request, Response
from fastapi.exception_handlers import http_exception_handler
from fastapi.middleware.cors import CORSMiddleware
from fastapi.openapi.utils import get_openapi
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.datastructures import MutableHeaders
from starlette.middleware.base import RequestResponseEndpoint
from starlette.responses import FileResponse
from starlette.status import (
    HTTP_200_OK,
    HTTP_400_BAD_REQUEST,
    HTTP_401_UNAUTHORIZED,
    HTTP_403_FORBIDDEN,
    HTTP_404_NOT_FOUND,
    HTTP_409_CONFLICT,
    HTTP_410_GONE,
    HTTP_422_UNPROCESSABLE_CONTENT,
    HTTP_500_INTERNAL_SERVER_ERROR,
)
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from ..access_control.protocols import AccessPolicy
from ..access_control.scopes import ScopeName
from ..adapters.utils import ColumnMismatchError
from ..authenticators import ProxiedOIDCAuthenticator
from ..broker._brokers import (
    BrokerNotFoundError,
    BrokerPermissionError,
    BrokerUnsupportedError,
)
from ..broker.policy import BrokerRequestContextMiddleware
from ..catalog.adapter import WouldDeleteData
from ..config import (
    Authentication,
    Config,
    Database,
    MetricsConfig,
    construct_build_app_kwargs,
    parse_configs,
)
from ..graph.router import create_router as get_links_router
from ..media_type_registration import (
    CompressionRegistry,
    SerializationRegistry,
    default_compression_registry,
    default_deserialization_registry,
    default_serialization_registry,
)
from ..query_registration import QueryRegistry, default_query_registry
from ..type_aliases import AppTask, TaskMap
from ..utils import (
    SHARE_TILED_PATH,
    BrokenLink,
    Conflicts,
    UnsafeIdentifier,
    UnsafePath,
    UnsupportedQueryType,
    contained_path,
)
from ..validation_registration import ValidationRegistry, default_validation_registry
from ._backcompat import raw_python_tiled_client_version
from .authentication import move_api_key
from .compression import CompressionMiddleware
from .protocols import ExternalAuthenticator, InternalAuthenticator
from .router import get_metrics_router, get_router
from .settings import Settings, get_settings
from .utils import (
    API_KEY_COOKIE_NAME,
    CSRF_COOKIE_NAME,
    TRACE_ID_HEADER_NAME,
    get_root_url,
    get_trace_id,
    normalize_root_path,
    record_timing,
    request_is_https,
    request_trace_id,
)
from .webhook_router import UrlValidator, get_webhook_router
from .zarr import get_zarr_router_v2, get_zarr_router_v3

SAFE_METHODS = {"GET", "HEAD", "OPTIONS", "TRACE"}
SENSITIVE_COOKIES = {
    API_KEY_COOKIE_NAME,
}
CSRF_HEADER_NAME = "x-csrf"
CSRF_QUERY_PARAMETER = "csrf"

MINIMUM_SUPPORTED_PYTHON_CLIENT_VERSION = packaging.version.parse("0.1.0a104")
FASTAPI_VERSION = packaging.version.Version(importlib.metadata.version("fastapi"))

logger = logging.getLogger(__name__)
logger.setLevel("INFO")
handler = logging.StreamHandler()
handler.setLevel("DEBUG")
handler.setFormatter(logging.Formatter("%(message)s"))
logger.addHandler(handler)


# This is used to pass the currently-authenticated principal into the logger.
current_principal = contextvars.ContextVar("current_principal")


# Emitted by web-frontend's build; the prefix is unknown until runtime.
UI_BASE_TAG = '<base href="/ui/" />'


def render_ui_index(index_html: str, root_path: str) -> str:
    """Point the UI's <base> at the prefix this server is served under."""
    return index_html.replace(UI_BASE_TAG, f'<base href="{escape(root_path)}/ui/">')


def custom_openapi(app):
    """
    The app's openapi method will be monkey-patched with this.

    This is the approach the documentation recommends.

    https://fastapi.tiangolo.com/advanced/extending-openapi/
    """
    from .. import __version__

    if app.openapi_schema:
        return app.openapi_schema
    # Customize heading.
    openapi_schema = get_openapi(
        title="Tiled",
        version=__version__,
        description="Structured data access service",
        routes=app.routes,
    )
    # Insert refreshUrl.
    openapi_schema["components"]["securitySchemes"]["OAuth2PasswordBearer"]["flows"][
        "password"
    ]["refreshUrl"] = "token/refresh"
    app.openapi_schema = openapi_schema
    return app.openapi_schema


def _find_catalog_context(tree):
    """
    Find a catalog database context within the served tree.

    The access tags parser needs the catalog's database settings (the URI) to
    read tag definitions. The served tree may be a single catalog adapter, or a
    MapAdapter nesting several catalog mounts (e.g. /foo, /bar mounted from the
    same catalog database). Walk only the already-materialized, dict-backed
    mount structure and return the first catalog context found (any one
    suffices: access tags are a single shared namespace written to one catalog
    database). In particular, do not use MapAdapter.values(): a MapAdapter may
    wrap a lazy mapping whose values are data adapters, and inspecting them
    would construct catalog data during application startup.

    Returns the context, or None if the tree contains no catalog adapter.
    """
    context = getattr(tree, "context", None)
    if context is not None:
        return context
    mapping = getattr(tree, "_mapping", None)
    if isinstance(mapping, dict):
        for child in mapping.values():
            found = _find_catalog_context(child)
            if found is not None:
                return found
    return None


def build_app(
    tree,
    authentication: Authentication | None = None,
    server_settings=None,
    query_registry: QueryRegistry | None = None,
    serialization_registry: SerializationRegistry | None = None,
    deserialization_registry: SerializationRegistry | None = None,
    compression_registry: CompressionRegistry | None = None,
    validation_registry: ValidationRegistry | None = None,
    tasks: dict[str, list[AppTask]] | None = None,
    scalable=False,
    access_policy: AccessPolicy | None = None,
    include_routers: list[APIRouter] | None = None,
    webhook_url_validator: UrlValidator | None = None,
):
    """
    Serve a Tree

    Parameters
    ----------
    tree : Tree
    authentication: dict, optional
        Dict of authentication configuration.
    server_settings: dict, optional
        Dict of other server configuration.
    access_policy: AccessPolicy, optional
        AccessPolicy object encoding rules for which users can see which entries.
    webhook_url_validator : callable, optional
        An async callable ``(WebhookRegistrationRequest) -> None`` invoked when
        a webhook is registered.  Raise ``HTTPException`` to reject the request.
        When ``None`` (default), a validator is built from ``WebhooksConfig``
        (enforces HTTPS and blocks SSRF targets unless ``allow_http`` or
        ``allow_private_addresses`` are set).  Pass ``_noop_url_validator`` to
        skip all checks, e.g. for ``SimpleTiledServer``.
    """
    authentication = authentication or Authentication()
    authenticators = authentication.authenticators
    server_settings = server_settings or {}
    query_registry = query_registry or default_query_registry
    serialization_registry = serialization_registry or default_serialization_registry
    deserialization_registry = (
        deserialization_registry or default_deserialization_registry
    )
    compression_registry = compression_registry or default_compression_registry
    validation_registry = validation_registry or default_validation_registry

    tasks: TaskMap = {
        "startup": (tasks or {}).get("startup", []),
        "background": (tasks or {}).get("background", []),
        "shutdown": (tasks or {}).get("shutdown", []),
    }
    # The tasks are collected at config-parsing time off of the sub-trees.
    # Collect the tasks off the root tree here, so that it works when
    # a single tree is passed to build_app(...) directly, as happens in the tests.
    tasks["startup"].extend(getattr(tree, "startup_tasks", []))
    tasks["background"].extend(getattr(tree, "background_tasks", []))
    tasks["shutdown"].extend(getattr(tree, "shutdown_tasks", []))

    if scalable:
        streaming_cache = server_settings.get("streaming_cache", None)
        if streaming_cache and (streaming_cache.get("uri") or "").startswith("memory"):
            raise UnscalableConfig(
                dedent(
                    """
                    In a scaled (multi-process) deployment, Tiled cannot
                    use memory as its streaming datastore.

                    """
                )
            )
        if authenticators:
            # Even if the deployment allows public, anonymous access, secret
            # keys are needed to generate JWTs for any users that do log in.
            if not authentication.secret_keys and "TILED_SECRET_KEYS" not in os.environ:
                raise UnscalableConfig(
                    dedent(
                        """
                        In a scaled (multi-process) deployment, when Tiled is configured with an
                        Authenticator, secret keys must be provided via configuration like

                        authentication:
                          secret_keys:
                            - SECRET
                          ...

                        or via the environment variable TILED_SECRET_KEYS.\
                        """,
                    )
                )
            # Multi-user authentication requires a database. We cannot fall
            # back to the default of an in-memory SQLite database in a
            # horizontally scaled deployment.
            if not (db := server_settings.get("database")) or not db.uri:
                raise UnscalableConfig(
                    dedent(
                        """
                        In a scaled (multi-process) deployment, when Tiled is configured with an
                        Authenticator, a persistent database must be provided via configuration like

                        database:
                          uri: sqlite:////path/to/database.sqlite

                        """
                    )
                )
        else:
            # No authentication provider is configured, so no secret keys are
            # needed, but a single-user API key must be set.
            if not (
                authentication.single_user_api_key
                or ("TILED_SINGLE_USER_API_KEY" in os.environ)
            ):
                raise UnscalableConfig(
                    dedent(
                        """
                        In a scaled (multi-process) deployment, when Tiled is configured for
                        single-user access (i.e. without an Authenticator) a single-user API key must
                        be provided via configuration like

                        authentication:
                          single_user_api_key: SECRET
                          ...

                        or via the environment variable TILED_SINGLE_USER_API_KEY.\
                        """,
                    )
                )

    # If we reach here, the no configuration problems were found.

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        "Manage lifespan events for each event loop that the app runs in"
        try:
            await startup_event()
            yield
        finally:
            await shutdown_event()

    # FastAPI >=0.142 ships built-in OpenTelemetry support that, when
    # `OTEL_EXPORTER_OTLP_ENDPOINT` (or a related variable) is set,
    # auto-registers its own OTLP export pipeline on the global tracer
    # provider. Tiled configures and manages its own tracing pipeline (see
    # `_setup_opentelemetry_tracing`), so FastAPI's auto-configuration
    # would register a second exporter and emit every span twice. Opt out.
    kwargs = dict(lifespan=lifespan, strict_content_type=False)
    if FASTAPI_VERSION >= packaging.version.Version("0.142"):
        kwargs["telemetry"] = {"auto_configure": False}

    app = FastAPI(**kwargs)

    # Healthcheck for deployment to containerized systems, needs to preempt other responses.
    # Standardized for Kubernetes, but also used by other systems.
    @app.get("/healthz", status_code=200)
    async def healthz():
        return {"status": "ready"}

    if SHARE_TILED_PATH:
        # If the distribution includes static assets, serve UI routes.

        index_html_path = Path(SHARE_TILED_PATH, "ui", "index.html")
        index_html = index_html_path.read_text() if index_html_path.is_file() else None
        # Without the tag the UI only works unmounted; a vendored UI is fine.
        if index_html is not None and UI_BASE_TAG not in index_html:
            logger.warning(
                "%s lacks %s; serving it unmodified, so it works only at /.",
                index_html_path,
                UI_BASE_TAG,
            )

        @app.get("/favicon.ico", include_in_schema=False)
        async def favicon():
            icon_path = Path(SHARE_TILED_PATH, "ui", "tiled-icon.ico")
            if icon_path.is_file():
                return FileResponse(icon_path)
            raise HTTPException(status_code=HTTP_404_NOT_FOUND)

        @app.get("/ui/{path:path}")
        async def ui(
            request: Request,
            path,
            _=Depends(move_api_key),
        ):
            response = await lookup_file(request, path)
            return response

        async def lookup_file(request: Request, path, try_app=True):
            if not path:
                path = "index.html"
            if path == "index.html" and index_html is not None:
                return Response(
                    content=render_ui_index(
                        index_html, normalize_root_path(request.scope.get("root_path"))
                    ),
                    media_type="text/html",
                    # A stale index references asset filenames that an upgrade
                    # has already removed.
                    headers={"Cache-Control": "no-store"},
                )
            try:
                # The path comes from the request URL. Serve only files of the
                # UI distribution.
                full_path = await anyio.to_thread.run_sync(
                    contained_path, Path(SHARE_TILED_PATH, "ui"), path
                )
            except UnsafePath:
                raise HTTPException(status_code=HTTP_404_NOT_FOUND)
            try:
                stat_result = await anyio.to_thread.run_sync(os.stat, full_path)
            except PermissionError:
                raise HTTPException(status_code=HTTP_401_UNAUTHORIZED)
            except FileNotFoundError:
                # This may be a URL that has meaning to the client-side application,
                # such as /ui//metadata/a/b/c.
                # Serve index.html and let the client-side application sort it out.
                if try_app:
                    response = await lookup_file(request, "index.html", try_app=False)
                    return response
                raise HTTPException(status_code=HTTP_404_NOT_FOUND)
            except OSError:
                raise
            return FileResponse(
                full_path,
                stat_result=stat_result,
                status_code=HTTP_200_OK,
            )

        app.mount(
            "/static",
            StaticFiles(directory=Path(SHARE_TILED_PATH, "static")),
            name="ui",
        )
        templates = Jinja2Templates(Path(SHARE_TILED_PATH, "templates"))

        @app.get("/", response_class=HTMLResponse)
        async def index(
            request: Request,
            _=Depends(move_api_key),
        ):
            return templates.TemplateResponse(
                request,
                "index.html",
                {
                    # This is used to construct the link to the React UI.
                    "root_url": get_root_url(request),
                    # If defined, this adds a Binder link to the page.
                    "binder_link": os.getenv("TILED_BINDER_LINK"),
                },
            )

        TILED_UI_SETTINGS = os.getenv("TILED_UI_SETTINGS")
        if TILED_UI_SETTINGS is None:
            TILED_UI_SETTINGS = Path(
                SHARE_TILED_PATH, "static", "default_ui_settings.yml"
            )
        if TILED_UI_SETTINGS != "":
            # If "", the settings are being served some other way, such as by
            # nginx, perhaps because the API is served from a sub-path of this netloc.

            # The settings are YAML-formatted because that is more readable and supports
            # comments. But they are served as JSON because that is easy to deal with
            # on the client side.
            ui_settings = yaml.safe_load(Path(TILED_UI_SETTINGS).read_text())

            @app.get("/tiled-ui-settings")
            async def tiled_ui_settings(request: Request):
                root_path = normalize_root_path(request.scope.get("root_path"))
                api_url = ui_settings["api_url"]
                if root_path and api_url.startswith("/"):
                    return {**ui_settings, "api_url": f"{root_path}{api_url}"}
                return ui_settings

    @app.exception_handler(Conflicts)
    async def conflicts_exception_handler(request: Request, exc: Conflicts):
        message = exc.args[0]
        return JSONResponse(status_code=HTTP_409_CONFLICT, content={"detail": message})

    @app.exception_handler(UnsupportedQueryType)
    async def unsupported_query_type_exception_handler(
        request: Request, exc: UnsupportedQueryType
    ):
        query_type = exc.args[0]
        return JSONResponse(
            status_code=HTTP_400_BAD_REQUEST,
            content={
                "detail": f"The query type {query_type!r} is not supported on this node."
            },
        )

    @app.exception_handler(BrokerUnsupportedError)
    async def broker_unsupported_error_handler(
        request: Request, exc: BrokerUnsupportedError
    ):
        return JSONResponse(
            status_code=501,
            content={"detail": str(exc)},
        )

    @app.exception_handler(WouldDeleteData)
    async def would_delete_data_exception_handler(
        request: Request, exc: WouldDeleteData
    ):
        return JSONResponse(
            status_code=HTTP_409_CONFLICT,
            content={"detail": exc.args[0]},
        )

    @app.exception_handler(BrokenLink)
    async def broken_link_exception_handler(request: Request, exc: BrokenLink):
        return JSONResponse(
            status_code=HTTP_410_GONE,
            content={"detail": exc.args[0]},
        )

    @app.exception_handler(UnsafeIdentifier)
    async def unsafe_identifier_exception_handler(
        request: Request, exc: UnsafeIdentifier
    ):
        return JSONResponse(
            status_code=HTTP_422_UNPROCESSABLE_CONTENT,
            content={"detail": exc.args[0]},
        )

    @app.exception_handler(UnsafePath)
    async def unsafe_path_exception_handler(request: Request, exc: UnsafePath):
        return JSONResponse(
            status_code=HTTP_422_UNPROCESSABLE_CONTENT,
            content={"detail": exc.args[0]},
        )

    @app.exception_handler(ColumnMismatchError)
    async def column_mismatch_exception_handler(
        request: Request, exc: ColumnMismatchError
    ):
        return JSONResponse(
            status_code=HTTP_422_UNPROCESSABLE_CONTENT,
            content={"detail": exc.args[0]},
        )

    # Translate broker failures without changing how unrelated filesystem
    # errors from ordinary in-process routes are handled.
    @app.exception_handler(BrokerPermissionError)
    async def broker_permission_error_handler(
        request: Request, exc: BrokerPermissionError
    ):
        return JSONResponse(
            status_code=HTTP_403_FORBIDDEN,
            content={"detail": str(exc) or "Permission denied"},
        )

    @app.exception_handler(BrokerNotFoundError)
    async def broker_not_found_error_handler(
        request: Request, exc: BrokerNotFoundError
    ):
        return JSONResponse(
            status_code=HTTP_404_NOT_FOUND,
            content={"detail": str(exc) or "Not found"},
        )

    # This list will be mutated when settings are processed at app startup.
    app.state.allow_origins = []
    app.add_middleware(
        CORSMiddleware,
        allow_origins=app.state.allow_origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
        # If we restrict the allowed_headers in future, remember to include
        # exemptions for these, related to asgi_correlation_id.
        # allow_headers=["X-Requested-With", "X-Tiled-Request-ID"],
        expose_headers=["X-Tiled-Request-ID", TRACE_ID_HEADER_NAME],
    )

    @app.exception_handler(Exception)
    async def unhandled_exception_handler(
        request: Request, exc: Exception
    ) -> JSONResponse:
        headers = {"X-Tiled-Request-ID": correlation_id.get() or ""}
        # This response bypasses TraceIdMiddleware, so add the trace ID here.
        if trace_id := get_trace_id():
            headers[TRACE_ID_HEADER_NAME] = trace_id
        return await http_exception_handler(
            request,
            HTTPException(
                HTTP_500_INTERNAL_SERVER_ERROR,
                "Internal server error",
                headers=headers,
            ),
        )

    router = get_router(
        query_registry,
        serialization_registry,
        deserialization_registry,
        validation_registry,
        authenticators,
    )
    app.include_router(router, prefix="/api/v1")
    webhooks_cfg = server_settings.get("webhooks")
    if webhooks_cfg is not None:
        kwargs = {}
        if webhook_url_validator is not None:
            kwargs["webhook_url_validator"] = webhook_url_validator
        app.include_router(get_webhook_router(webhooks_cfg, **kwargs), prefix="/api/v1")

    app.include_router(get_zarr_router_v2(), prefix="/zarr/v2")
    app.include_router(get_zarr_router_v3(), prefix="/zarr/v3")

    # The graph feature stores its tables in the catalog
    # database (entities.node_id is a foreign key to the catalog's nodes
    # table), so it is only available when serving a catalog-backed tree.
    # Note this is independent of `database:` config, which configures the
    # unrelated authn/session database.
    catalog_context = getattr(tree, "context", None)
    if catalog_context is not None:
        app.include_router(get_links_router(lambda: catalog_context.database_settings))

    # The Tree and Authenticator have the opportunity to add custom routes to
    # the server here. (Just for example, a Tree of BlueskyRuns uses this
    # hook to add a /documents route.) This has to be done before dependency_overrides
    # are processed, so we cannot just inject this configuration via Depends.
    # Ensure that routers are only included once.
    for custom_router in (include_routers or []) + getattr(tree, "include_routers", []):
        app.include_router(custom_router, prefix="/custom")
        app.include_router(custom_router, prefix="/api/v1")  # Back-compat

    app.state.access_policy = access_policy

    if authenticators:
        # Delay this imports to avoid delaying startup with the SQL and cryptography
        # imports if they are not needed.
        from .authentication import (
            add_external_routes,
            add_internal_routes,
            authentication_router,
            oauth2_scheme,
        )

        # For the OpenAPI schema, inject a OAuth2PasswordBearer URL.
        first_provider = next(iter(authenticators))
        oauth2_scheme.model.flows.password.tokenUrl = (
            f"/api/v1/auth/provider/{first_provider}/token"
        )
        # Authenticators provide Router(s) for their particular flow.
        # Collect them in the authentication_router.
        authentication_router = authentication_router()
        # This adds the universal routes like /session/refresh and /session/revoke.
        # Below we will add routes specific to our authentication providers.

        for provider, authenticator in authenticators.items():
            if isinstance(authenticator, InternalAuthenticator):
                add_internal_routes(authentication_router, provider, authenticator)
            elif isinstance(authenticator, ExternalAuthenticator):
                add_external_routes(authentication_router, provider, authenticator)
                if isinstance(authenticator, ProxiedOIDCAuthenticator):
                    app.state.provider = provider
            else:
                raise ValueError(f"unknown authenticator type {type(authenticator)}")
            for custom_router in getattr(authenticator, "include_routers", []):
                authentication_router.include_router(
                    custom_router, prefix=f"/provider/{provider}"
                )
        # And add this authentication_router itself to the app.
        app.include_router(authentication_router, prefix="/api/v1/auth")
        app.state.authenticated = True
    else:
        app.state.authenticated = False

    # Expose the root_tree here to make it accessible from endpoints via
    # request.app.state and in tests via client.context.app.state
    app.state.root_tree = tree

    @cache
    def override_get_settings():
        settings = get_settings()
        for item in [
            "allow_anonymous_access",
            "secret_keys",
            "single_user_api_key",
            "access_token_max_age",
            "refresh_token_max_age",
            "session_max_age",
        ]:
            if (value := getattr(authentication, item)) is not None:
                setattr(settings, item, value)
        for item in [
            "allow_origins",
            "response_bytesize_limit",
            "exact_count_limit",
            "reject_undeclared_specs",
            "expose_raw_assets",
        ]:
            if server_settings.get(item) is not None:
                setattr(settings, item, server_settings[item])

        database: Database = server_settings.get("database")  # type: ignore
        if database:
            if database.uri is not None:
                settings.database_settings.uri = database.uri
            if database.pool_size is not None:
                settings.database_settings.pool_size = database.pool_size
            if database.pool_pre_ping is not None:
                settings.database_settings.pool_pre_ping = database.pool_pre_ping
            if database.max_overflow is not None:
                settings.database_settings.max_overflow = database.max_overflow
            if database.init_if_not_exists is not None:
                settings.database_init_if_not_exists = database.init_if_not_exists
        if authenticators:
            # If we support authentication providers, we need a database, so if one is
            # not set, use a SQLite database in memory. Horizontally scaled deployments
            # must specify a persistent database.
            settings.database_settings.uri = (
                settings.database_settings.uri
                or "sqlite:///file:authdb?mode=memory&cache=shared&uri=true"
            )
        if (
            authenticators
            and len(authenticators) == 1
            and isinstance(
                authenticator := next(iter(authenticators.values())),
                ProxiedOIDCAuthenticator,
            )
        ):
            settings.authenticator = authenticator
        return settings

    async def startup_event():
        from .. import __version__

        logger.info(f"Tiled version {__version__}")
        # Validate the single-user API key.
        settings: Settings = app.dependency_overrides[get_settings]()
        single_user_api_key = settings.single_user_api_key
        API_KEY_MSG = dedent(
            """
            Here are two ways to generate a good API key:

            # With openssl:
            openssl rand -hex 32

            # With Python:
            python -c "import secrets; print(secrets.token_hex(32))"

            """
        )
        if single_user_api_key is not None:
            if not single_user_api_key:
                raise ValueError(
                    dedent(
                        """
                        The single-user API key is set to an empty value. Perhaps the environment
                        variable TILED_SINGLE_USER_API_KEY is set to an empty string.
                        """
                        + API_KEY_MSG
                    )
                )
            if not single_user_api_key.isalnum():
                raise ValueError(
                    dedent(
                        """
                        The API key must only contain alphanumeric characters. We enforce this because
                        pasting other characters into a URL, as in ?api_key=..., can result in
                        confusing behavior due to ambiguous encodings.
                        """
                    )
                    + API_KEY_MSG
                )

        # Warn if any external authenticator lacks redirect_on_success.
        # Without it, browser-based OIDC login will show raw JSON tokens
        # instead of redirecting back to the web UI.
        for provider, authenticator in authenticators.items():
            if isinstance(authenticator, ExternalAuthenticator):
                if not getattr(authenticator, "redirect_on_success", None):
                    logger.warning(
                        f"External authenticator '{provider}' has no "
                        f"'redirect_on_success' configured. Browser-based login "
                        f"will return raw JSON tokens instead of redirecting to "
                        f"the web UI. Set redirect_on_success to your UI's "
                        f"auth-callback URL (e.g. "
                        f"'https://example.com/ui/auth-callback')."
                    )

        # Inject webhook_secret_keys into catalog contexts before startup tasks
        # run. When a 'webhooks:' config section is present, pass its
        # secret_keys (not the JWT auth keys). A non-None value enables the
        # dispatcher; None keeps it disabled.
        webhooks_config = server_settings.get("webhooks")
        context = getattr(tree, "context", None)
        if context is not None and hasattr(context, "webhook_secret_keys"):
            context.webhook_secret_keys = (
                list(webhooks_config.secret_keys)
                if webhooks_config is not None
                else None
            )

        # Run startup tasks collected from trees (adapters).
        for task in tasks["startup"]:
            await task()

        # Stash these to cancel this on shutdown.
        app.state.tasks = []
        # Trees and Authenticators can run tasks in the background.
        background_tasks: list[AppTask] = []
        background_tasks.extend(tasks["background"])
        for authenticator in authenticators:
            background_tasks.extend(getattr(authenticator, "background_tasks", []))
        for task in background_tasks:
            asyncio_task = asyncio.create_task(task())
            app.state.tasks.append(asyncio_task)

        app.state.allow_origins.extend(settings.allow_origins)

        if settings.database_settings.uri is not None:
            from sqlalchemy.ext.asyncio import AsyncSession

            from ..alembic_utils import (
                DatabaseUpgradeNeeded,
                UninitializedDatabase,
                check_database,
                revisions_accepted_at_startup,
            )
            from ..authn_database import orm
            from ..authn_database.alembic_constants import ALEMBIC_DIR
            from ..authn_database.core import (
                ALL_REVISIONS,
                REQUIRED_REVISION,
                initialize_authn_database,
                initialize_database,
                make_admin_by_identity,
                purge_expired,
            )
            from .connection_pool import is_memory_sqlite, open_database_connection_pool

            # This creates a connection pool and stashes it in a module-global
            # registry, keyed on database_settings, where it can be retrieved by
            # the Dependency get_database_session.
            engine = open_database_connection_pool(settings.database_settings)
            if is_memory_sqlite(engine.url):
                # Special-case for in-memory SQLite: Because it is transient we can
                # skip over anything related to migrations.
                await initialize_database(engine)
                logger.info("Transient in-memory database initialized.")
            else:
                redacted_url = engine.url._replace(password="[redacted]")
                try:
                    revision = await check_database(
                        engine,
                        REQUIRED_REVISION,
                        ALL_REVISIONS,
                        revisions_accepted_at_startup(ALEMBIC_DIR, REQUIRED_REVISION),
                    )
                except UninitializedDatabase:
                    if settings.database_init_if_not_exists:
                        # This is a blocking call (alembic drives its own event
                        # loop), so keep it off the event loop thread.
                        initialized = await asyncio.to_thread(
                            initialize_authn_database,
                            engine.url.render_as_string(hide_password=False),
                        )
                        if initialized:
                            logger.info(f"Initialized new database at {redacted_url}.")
                        else:
                            logger.info(
                                f"Connected to existing database at {redacted_url}."
                            )
                    else:
                        print(
                            dedent(
                                f"""

                                No database found at {redacted_url}

                                To create one, run:

                                    tiled admin init-database {redacted_url}
                                """
                            ),
                            file=sys.stderr,
                        )
                        raise
                except DatabaseUpgradeNeeded as err:
                    print(
                        dedent(
                            f"""

                            The database used by Tiled to store authentication-related information
                            was created using an older version of Tiled. It needs to be upgraded to
                            work with this version of Tiled.

                            Back up the database, and then run:

                                tiled admin upgrade-database {redacted_url}
                            """
                        ),
                        file=sys.stderr,
                    )
                    raise err from None
                else:
                    logger.info(f"Connected to existing database at {redacted_url}.")
                    if revision != REQUIRED_REVISION:
                        logger.warning(
                            f"The database at {redacted_url} is at revision "
                            f"{revision}, one behind the current revision "
                            f"{REQUIRED_REVISION}. This version of Tiled runs with "
                            "this database revision, but please upgrade it soon: "
                            f"tiled admin upgrade-database {redacted_url}"
                        )
            for admin in authentication.tiled_admins or []:
                logger.info(
                    f"Ensuring that principal with identity {admin} has role 'admin'"
                )
                async with AsyncSession(
                    engine, autoflush=False, expire_on_commit=False
                ) as session:
                    await make_admin_by_identity(
                        session,
                        identity_provider=admin.provider,
                        id=admin.id,
                    )

            if app.state.access_policy is not None and hasattr(
                app.state.access_policy, "access_tags_parser"
            ):
                # Access tag definitions live in the catalog database, so the
                # parser connects with the catalog's own database settings.
                access_tags_catalog_context = _find_catalog_context(tree)
                if access_tags_catalog_context is None:
                    raise ValueError(
                        "This access policy reads access tags from the catalog "
                        "database, so it requires a catalog-backed tree."
                    )
                await app.state.access_policy.access_tags_parser.connect(
                    access_tags_catalog_context.database_settings
                )
                # The scope set the catalog database enforces should match the
                # ScopeName enum this server is running. A disagreement here
                # points at a schema that was changed outside of a migration.
                enforced_scopes = await app.state.access_policy.access_tags_parser.get_enforced_scopes()
                # An empty set means the constraint is missing or could not be
                # read. The catalog then stores any value as a scope, so this
                # is reported on its own rather than compared: every scope
                # would otherwise look like a disagreement.
                if enforced_scopes:
                    unknown_scopes = enforced_scopes - {
                        scope.value for scope in ScopeName
                    }
                    if unknown_scopes:
                        logger.warning(
                            f"The catalog database accepts scopes that this "
                            f"version of Tiled does not define: "
                            f"{sorted(unknown_scopes)}. If any access tag "
                            f"grants one of these, Tiled cannot read that tag "
                            f"at all: every permission the tag grants is lost, "
                            f"and requests for data carrying it fail with an "
                            f"error rather than being denied. The catalog's "
                            f"scope constraint appears to have been altered "
                            f"outside of a migration. The catalog schema and "
                            f"the running version of Tiled need to be "
                            f"reconciled."
                        )
                    # The opposite direction. Only scopes that the policy is
                    # actually configured with are reported.
                    configured_scopes = {
                        getattr(scope, "value", scope)
                        for scope in getattr(app.state.access_policy, "scopes", ())
                    }
                    unstorable_scopes = configured_scopes - enforced_scopes
                    if unstorable_scopes:
                        logger.warning(
                            f"The catalog database cannot store scopes that "
                            f"this access policy is configured to grant: "
                            f"{sorted(unstorable_scopes)}. As a result, no "
                            f"access tag can grant them, so every operation "
                            f"that requires one is refused, and tag "
                            f"definitions may fail to compile. The catalog's "
                            f"scope constraint appears to have been altered "
                            f"outside of a migration. The catalog schema and "
                            f"the running version of Tiled need to be "
                            f"reconciled."
                        )
                else:
                    logger.error(
                        "Tiled could not read the set of scopes that the "
                        "catalog database enforces. The catalog will store "
                        "any value as a scope, and an access tag that grants "
                        "an unrecognized scope cannot be read at all: every "
                        "permission that tag grants is lost, and requests for "
                        "data carrying it fail with an error rather than "
                        "being denied. The catalog's scope constraint appears "
                        "to have been dropped outside of a migration. The "
                        "catalog schema and the running version of Tiled need "
                        "to be reconciled."
                    )

            async def purge_expired_sessions_and_api_keys():
                PURGE_INTERVAL = 600  # seconds
                while True:
                    try:
                        async with AsyncSession(
                            engine, autoflush=False, expire_on_commit=False
                        ) as db_session:
                            # Purge pending sessions first: they reference sessions,
                            # so clearing expired ones first lets the sessions they point to be deleted in turn.
                            num_expired_pending_sessions = await purge_expired(
                                db_session, orm.PendingSession
                            )
                            if num_expired_pending_sessions:
                                logger.info(
                                    f"Purged {num_expired_pending_sessions} "
                                    "expired PendingSessions from the database."
                                )
                            num_expired_sessions = await purge_expired(
                                db_session, orm.Session
                            )
                            if num_expired_sessions:
                                logger.info(
                                    f"Purged {num_expired_sessions} expired Sessions from the database."
                                )
                            num_expired_api_keys = await purge_expired(
                                db_session, orm.APIKey
                            )
                            if num_expired_api_keys:
                                logger.info(
                                    f"Purged {num_expired_api_keys} expired API keys from the database."
                                )
                    except Exception:
                        logger.warning(
                            "Failed to purge expired Sessions and API keys from the database.",
                            exc_info=True,
                        )
                    await asyncio.sleep(PURGE_INTERVAL)

            app.state.tasks.append(
                asyncio.create_task(purge_expired_sessions_and_api_keys())
            )

    async def shutdown_event():
        # Run shutdown tasks collected from trees (adapters).
        for task in tasks["shutdown"]:
            await task()

        # Stop background tasks, and wait for them to finish, before closing the
        # connection pool they may be using. If the pool were closed first, a task
        # cancelled mid-query could fail while cleaning up its session, and that
        # failure (raised in place of the CancelledError) could be caught by the
        # task's error handling, leaving it running and blocking shutdown.
        running_tasks = getattr(app.state, "tasks", [])
        for task in running_tasks:
            task.cancel()
        await asyncio.gather(*running_tasks, return_exceptions=True)

        settings: Settings = app.dependency_overrides[get_settings]()
        if settings.database_settings.uri is not None:
            from .connection_pool import close_database_connection_pool

            await close_database_connection_pool(settings.database_settings)

    app.add_middleware(
        CompressionMiddleware,
        compression_registry=compression_registry,
        minimum_size=1000,
    )

    @app.middleware("http")
    async def double_submit_cookie_csrf_protection(
        request: Request, call_next: RequestResponseEndpoint
    ):
        # https://cheatsheetseries.owasp.org/cheatsheets/Cross-Site_Request_Forgery_Prevention_Cheat_Sheet.html#double-submit-cookie
        csrf_cookie = request.cookies.get(CSRF_COOKIE_NAME)
        if (request.method not in SAFE_METHODS) and set(request.cookies).intersection(
            SENSITIVE_COOKIES
        ):
            if not csrf_cookie:
                return Response(
                    status_code=HTTP_403_FORBIDDEN,
                    content="Expected tiled_csrf_token cookie",
                )
            # Get the token from the Header or (if not there) the query parameter.
            csrf_token = request.headers.get(CSRF_HEADER_NAME)
            if csrf_token is None:
                csrf_token = request.query_params.get(CSRF_QUERY_PARAMETER)
            if not csrf_token:
                return Response(
                    status_code=HTTP_403_FORBIDDEN,
                    content=f"Expected {CSRF_QUERY_PARAMETER} query parameter or {CSRF_HEADER_NAME} header",
                )
            # Securely compare the token with the cookie.
            if not secrets.compare_digest(csrf_token, csrf_cookie):
                return Response(
                    status_code=HTTP_403_FORBIDDEN,
                    content="Double-submit CSRF tokens do not match",
                )

        response = await call_next(request)
        if not csrf_cookie:
            response.set_cookie(
                key=CSRF_COOKIE_NAME,
                value=secrets.token_urlsafe(32),
                httponly=True,
                samesite="lax",
                secure=request_is_https(request),
            )
        return response

    @app.middleware("http")
    async def client_compatibility_check(
        request: Request, call_next: RequestResponseEndpoint
    ):
        raw_version = raw_python_tiled_client_version(request)
        if raw_version is not None:
            try:
                parsed_version = packaging.version.parse(raw_version)
            except Exception as caught_exception:
                invalid_version_message = (
                    f"Python Tiled client version is reported as {raw_version}. "
                    "This cannot be parsed as a valid version."
                )
                logger.warning(invalid_version_message)
                if isinstance(caught_exception, packaging.version.InvalidVersion):
                    warnings.warn(invalid_version_message)
            else:
                if (not parsed_version.is_devrelease) and (
                    parsed_version < MINIMUM_SUPPORTED_PYTHON_CLIENT_VERSION
                ):
                    return JSONResponse(
                        status_code=HTTP_400_BAD_REQUEST,
                        content={
                            "detail": (
                                f"Python Tiled client reports version {parsed_version}. "
                                f"Version {MINIMUM_SUPPORTED_PYTHON_CLIENT_VERSION} or higher "
                                "is needed to communicate with this Tiled server."
                            ),
                        },
                    )
        response = await call_next(request)
        return response

    @app.middleware("http")
    async def set_cookies(request: Request, call_next: RequestResponseEndpoint):
        "This enables dependencies to inject cookies that they want to be set."
        # Create some Request state, to be (possibly) populated by dependencies.
        request.state.cookies_to_set = []
        response = await call_next(request)
        for params in request.state.cookies_to_set:
            params.setdefault("httponly", True)
            params.setdefault("samesite", "lax")
            # Over HTTPS, a cookie is sent back over HTTPS only.
            params.setdefault("secure", request_is_https(request))
            response.set_cookie(**params)
        return response

    app.openapi = partial(custom_openapi, app)
    app.dependency_overrides[get_settings] = override_get_settings

    @app.middleware("http")
    async def capture_metrics(request: Request, call_next: RequestResponseEndpoint):
        """
        Place metrics in Server-Timing header, in accordance with HTTP spec.
        """
        # https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Server-Timing
        # https://w3c.github.io/server-timing/#the-server-timing-header-field
        # This information seems safe to share because the user can easily
        # estimate it based on request/response time, but if we add more detailed
        # information here we should keep in mind security concerns and perhaps
        # only include this for certain users.
        # Initialize a dict that routes and dependencies can stash metrics in.
        metrics = collections.defaultdict(lambda: collections.defaultdict(lambda: 0))
        request.state.metrics = metrics
        # Record the overall application time.
        with record_timing(metrics, "app"):
            response = await call_next(request)
        # Server-Timing specifies times should be in milliseconds.
        # Prometheus specifies times should be in seconds.
        # Therefore, we store as seconds and convert to ms for Server-Timing here.
        # That is what the factor of 1000 below is doing.
        response.headers["Server-Timing"] = ", ".join(
            f"{key};"
            + ";".join(
                (
                    f"{metric}={value * 1000:.1f}"
                    if metric == "dur"
                    else f"{metric}={value:.1f}"
                )
                for metric, value in metrics_.items()
            )
            for key, metrics_ in metrics.items()
        )
        return response

    metrics_config: MetricsConfig = server_settings.get("metrics", MetricsConfig())
    if metrics_config.prometheus:
        # PROMETHEUS_MULTIPROC_DIR puts prometheus_client in multiprocess mode
        # (for e.g. gunicorn) which uses a directory of memory-mapped files.
        # If that environment variable is set, check that the directory exists
        # and is writable.
        prometheus_multiproc_dir = os.getenv("PROMETHEUS_MULTIPROC_DIR", None)
        if prometheus_multiproc_dir:
            if not Path(prometheus_multiproc_dir).is_dir():
                raise ValueError(
                    "prometheus enabled and PROMETHEUS_MULTIPROC_DIR is set but "
                    f"({prometheus_multiproc_dir}) is not a directory"
                )
            if not os.access(prometheus_multiproc_dir, os.W_OK):
                raise ValueError(
                    "prometheus enabled and PROMETHEUS_MULTIPROC_DIR is set but "
                    f"({prometheus_multiproc_dir}) is not writable"
                )

        from . import metrics

        app.include_router(get_metrics_router(), prefix="/api/v1")

        @app.middleware("http")
        async def capture_metrics_prometheus(
            request: Request, call_next: RequestResponseEndpoint
        ):
            try:
                response = await call_next(request)
            except Exception:
                # Make an ephemeral response solely for 'capture_request_metrics'.
                # It will only be used in the 'finally' clean-up block.
                only_for_metrics = Response(status_code=HTTP_500_INTERNAL_SERVER_ERROR)
                response = only_for_metrics
                # Now re-raise the exception so that the server can generate and
                # send an appropriate response to the client.
                raise
            finally:
                metrics.capture_request_metrics(request, response)

            # This is a *real* response (i.e., not the 'only_for_metrics' response).
            # An exception above would have triggered an early exit.
            return response

    @app.middleware("http")
    async def current_principal_logging_filter(
        request: Request, call_next: RequestResponseEndpoint
    ):
        # Set a default, which may be overridden below by authentication code.
        request.state.principal = None
        response = await call_next(request)
        current_principal.set(request.state.principal)
        return response

    app.add_middleware(
        CorrelationIdMiddleware,
        header_name="X-Tiled-Request-ID",
        generator=lambda: secrets.token_hex(8),
    )
    app.add_middleware(BrokerRequestContextMiddleware)

    _setup_opentelemetry_tracing(app)

    return app


def _setup_opentelemetry_tracing(app: FastAPI) -> None:
    """Enable OpenTelemetry request tracing when an OTLP endpoint is configured.

    Tracing is activated only when the standard `OTEL_EXPORTER_OTLP_ENDPOINT`
    environment variable is set, so it is off by default and adds no overhead
    unless explicitly enabled. Spans are exported over OTLP/HTTP.
    """
    if not os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT"):
        return
    try:
        from opentelemetry import trace
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import (
            OTLPSpanExporter,
        )
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
    except ImportError:
        logger.warning(
            "OTEL_EXPORTER_OTLP_ENDPOINT is set but the OpenTelemetry packages "
            "are not installed; tracing is disabled."
        )
        return

    # Configure the global tracer provider once per process.
    if not isinstance(trace.get_tracer_provider(), TracerProvider):
        resource = Resource.create(
            {"service.name": os.getenv("OTEL_SERVICE_NAME", "tiled")}
        )
        provider = TracerProvider(resource=resource)
        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
        trace.set_tracer_provider(provider)
    FastAPIInstrumentor.instrument_app(app)
    app.add_middleware(TraceIdMiddleware)

    # Emit spans for calls to the PostgreSQL driver (asyncpg), Redis, and
    # outbound HTTP (httpx: OIDC, webhooks, external policy servers). These
    # patch the libraries globally, so they are no-ops until a request uses them.
    try:
        from opentelemetry.instrumentation.asyncpg import AsyncPGInstrumentor
    except ImportError:
        pass
    else:
        AsyncPGInstrumentor().instrument()
    try:
        from opentelemetry.instrumentation.redis import RedisInstrumentor
    except ImportError:
        pass
    else:
        RedisInstrumentor().instrument()
    try:
        # Tiled's HTTP clients (webhook delivery, OIDC, external access
        # policies) are httpx2 clients, which the httpx instrumentation traces
        # through its httpx2 instrumentor (0.65b0 or newer).
        from opentelemetry.instrumentation.httpx import HTTPX2ClientInstrumentor
    except ImportError:
        pass
    else:

        def _set_peer_service(span, request):
            # Name the downstream dependency so it becomes its own node in the
            # Tempo service graph (via peer.service) and is filterable in Jaeger.
            # Bundle every webhook delivery under a single 'webhooks' node; name
            # other outbound calls (OIDC, external policy servers) by their host.
            if span is None or not span.is_recording():
                return
            if "x-tiled-event-id" in request.headers:
                span.set_attribute("peer.service", "webhooks")
            elif request.url.host:
                span.set_attribute("peer.service", request.url.host)

        async def _set_peer_service_async(span, request):
            _set_peer_service(span, request)

        HTTPX2ClientInstrumentor().instrument(
            request_hook=_set_peer_service,
            async_request_hook=_set_peer_service_async,
        )


class TraceIdMiddleware:
    """Link the request's trace and its correlation ID.

    Add the trace ID to the response headers (`X-Tiled-Trace-ID`), so a user or
    client can report the trace of a failed or slow request, and record it in
    `request_trace_id` for the log lines (see `logging_config.TraceIdFilter`).
    Record the correlation ID (`X-Tiled-Request-ID`) on the request's server span
    as `tiled.request_id`, so the trace can also be found from the correlation ID.
    Added only when tracing is enabled. Responses to unhandled exceptions bypass
    this middleware; the exception handler adds the header itself.
    """

    def __init__(self, app: ASGIApp) -> None:
        from opentelemetry import trace

        self.app = app
        self._get_current_span = trace.get_current_span

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        trace_id = get_trace_id() if scope["type"] == "http" else None
        if trace_id is None:
            await self.app(scope, receive, send)
            return
        request_trace_id.set(trace_id)
        # This middleware runs directly inside the FastAPI instrumentation, so the
        # current span is the request's server span.
        server_span = self._get_current_span()
        response_started = False

        def record_request_id() -> None:
            # The correlation ID is assigned by CorrelationIdMiddleware, which runs
            # inside this one, so it is only available once the request is handled.
            if request_id := correlation_id.get():
                server_span.set_attribute("tiled.request_id", request_id)

        async def send_with_trace_id(message: Message) -> None:
            nonlocal response_started
            if message["type"] == "http.response.start":
                response_started = True
                MutableHeaders(scope=message).append(TRACE_ID_HEADER_NAME, trace_id)
                # Record it now: the server span ends once the response is sent.
                record_request_id()
            await send(message)

        try:
            await self.app(scope, receive, send_with_trace_id)
        finally:
            if not response_started:
                # An unhandled exception: the response is sent by the exception
                # handler, outside this middleware, and the span is still open.
                record_request_id()


def build_app_from_config(config: Config | dict[str, Any], scalable=False):
    """
    Convenience function that calls build_app(...) given config as parsed Config instance

    If passed an unparsed dict, it will attempt to convert it to Config but
    will omit any path handling around imports.
    """

    if isinstance(config, dict):
        config = Config.model_validate(config)
    kwargs = construct_build_app_kwargs(config)
    return build_app(scalable=scalable, **kwargs)


def app_factory():
    """
    Return an ASGI app instance.

    Use a configuration file at the path specified by the environment variable
    TILED_CONFIG or, if unset, at the default path "./config.yml".

    This is intended to be used for horizontal deployment (using gunicorn, for
    example) where only a module and instance or factory can be specified.
    """
    config_path = os.getenv("TILED_CONFIG", "config.yml")
    logger.info(f"Using configuration from {Path(config_path).absolute()}")

    parsed_config = parse_configs(config_path)

    # This config was already validated when it was parsed. Do not re-validate.
    web_app = build_app_from_config(parsed_config)
    uvicorn_config = parsed_config.uvicorn
    print_server_info(
        web_app,
        host=uvicorn_config.get("host", "127.0.0.1"),
        port=uvicorn_config.get("port", 8000),
    )
    return web_app


def __getattr__(name):
    """
    This supports tiled.server.app.app by creating app on demand.
    """
    if name == "app":
        try:
            return app_factory()
        except Exception as err:
            raise Exception("Failed to create app.") from err
    raise AttributeError(name)


def print_server_info(
    web_app: FastAPI,
    host: str = "127.0.0.1",
    port: int = 8000,
    include_api_key: bool = False,
):
    settings = get_settings()

    if settings.allow_anonymous_access:
        print(
            """
    Tiled server is running in "public" mode, permitting open, anonymous access
    for reading. Any data that is not specifically controlled with an access
    policy will be visible to anyone who can connect to this server.
""",
            file=sys.stderr,
        )
    if not web_app.state.authenticated and include_api_key:
        print(
            f"""
    Navigate a web browser or connect a Tiled client to:

    http://{host}:{port}?api_key={settings.single_user_api_key}

""",
            file=sys.stderr,
        )
    if settings.allow_anonymous_access:
        print(
            """    Because this server is public, the '?api_key=...' portion of
    the URL is needed only for _writing_ data (if applicable).

""",
            file=sys.stderr,
        )


class UnscalableConfig(Exception):
    pass
