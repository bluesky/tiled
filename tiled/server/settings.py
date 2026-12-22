import secrets
from datetime import timedelta
from functools import cache
from typing import Any

from pydantic import Field
from pydantic.dataclasses import dataclass
from pydantic_settings import BaseSettings, SettingsConfigDict
from starlette.requests import HTTPConnection

# Keyword arguments Tiled passes to uvicorn wherever it runs the server.
# reset_contextvars: handle each request in a fresh context. Without it, uvicorn may
# create the task of a request from within the completion of the previous request on
# the same connection, so the task inherits that request's context variables
# (python/cpython#140947), e.g. its OpenTelemetry span, to which the new request's
# span is then wrongly parented.
UVICORN_DEFAULTS: dict[str, Any] = {"reset_contextvars": True}


# hashable cache key for use in tiled.server.connection_pool
@dataclass(unsafe_hash=True)
class DatabaseSettings:
    uri: str | None = None
    pool_size: int = 5
    pool_pre_ping: bool = True
    max_overflow: int = 5


class Settings(BaseSettings):
    """A BaseSettings object defining configuration for the tiled instance.
    For loading variables from the environment, prefix with TILED_ and see:
    https://docs.pydantic.dev/latest/concepts/pydantic_settings/#parsing-environment-variable-values
    """

    tree: Any = None
    allow_anonymous_access: bool = False
    allow_origins: list[str] = Field(default_factory=list)
    authenticator: Any = None
    # These 'single user' settings are only applicable if authenticator is None.
    single_user_api_key: str = secrets.token_hex(32)
    # The first key will be used for encryption. Each key will be tried in turn for decryption.
    secret_keys: list[str] = [secrets.token_hex(32)]
    access_token_max_age: timedelta = timedelta(minutes=15)
    refresh_token_max_age: timedelta = timedelta(days=7)
    session_max_age: timedelta = timedelta(days=365)
    # Put a fairly low limit on the maximum size of one chunk, keeping in mind
    # that data should generally be chunked. When we implement async responses,
    # we can raise this global limit.
    response_bytesize_limit: int = 300_000_000  # 300 MB
    # The largest number of items in a container for which the metadata endpoint
    # will return the exact count; this becomes the lower bound on the stimate if
    # an approximate number can not be obtained otherwise.
    exact_count_limit: int = 100
    reject_undeclared_specs: bool = False
    # "env_prefix does not apply to fields with alias"
    # https://docs.pydantic.dev/latest/concepts/pydantic_settings/#environment-variable-names
    database_settings: DatabaseSettings = Field(
        DatabaseSettings(), validation_alias="TILED_DATABASE"
    )
    # Connection pool configurations for catalog and storage DBs
    catalog_pool_size: int = 5
    storage_pool_size: int = 5
    catalog_max_overflow: int = 10
    storage_max_overflow: int = 10
    database_init_if_not_exists: bool = False
    expose_raw_assets: bool = True

    model_config = SettingsConfigDict(
        env_prefix="TILED_",
        nested_model_default_partial_update=True,
        env_nested_delimiter="_",
    )


@cache
def _settings_from_environment() -> Settings:
    return Settings()


def get_settings(connection: HTTPConnection = None) -> Settings:  # type: ignore[assignment]
    """
    The settings of the server that handles a request.

    As a dependency of a route, this returns the settings of the application,
    which `build_app` places on `app.state`. The application does not register
    them in `app.dependency_overrides`: while that is not empty, FastAPI
    analyzes every dependency of a route again on every request.

    Called without a connection, or for an application that was not made by
    `build_app`, this returns the settings read from the environment.
    """
    if connection is not None:
        app_settings = getattr(connection.app.state, "get_settings", None)
        if app_settings is not None:
            return app_settings()  # type: ignore[no-any-return]
    return _settings_from_environment()


# The settings read from the environment are cached, and tests clear them.
get_settings.cache_clear = _settings_from_environment.cache_clear  # type: ignore[attr-defined]
