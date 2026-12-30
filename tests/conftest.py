import io
import logging
import os
import secrets
import sys
import tempfile
from pathlib import Path
from typing import Any

import asyncpg
import pytest
import pytest_asyncio
import stamina
from sqlalchemy.ext.asyncio import create_async_engine

from tiled import profiles
from tiled.authn_database.core import initialize_authn_database
from tiled.catalog import from_uri, in_memory
from tiled.client import Context, from_context
from tiled.client._protocol.request import RequestDraft
from tiled.config import Authentication
from tiled.server.app import build_app
from tiled.server.settings import get_settings
from tiled.utils import ensure_specified_sql_driver, ensure_uri

from .utils import enter_username_password as utils_enter_uname_passwd
from .utils import temp_postgres, temp_postgres_sync


@pytest.fixture(autouse=True, scope="session")
def deactivate_retries():
    "Deactivate HTTP retries."
    stamina.set_active(False)


@pytest.fixture
def retries_enabled():
    "Enable HTTP retries (see `deactivate_retries`), without backoff."
    stamina.set_active(True)
    try:
        with stamina.set_testing(True, attempts=3):
            yield
    finally:
        stamina.set_active(False)


@pytest.fixture(autouse=True, scope="session")
def s3_bucket_uri():
    """Provide an S3 endpoint for object-storage tests via TILED_TEST_BUCKET.

    If TILED_TEST_BUCKET is already set (e.g. pointing at a real MinIO/S3),
    respect it. Otherwise, start an in-process ``moto`` S3 server for the
    duration of the test session and point TILED_TEST_BUCKET at it, so the
    object-storage tests run without any external service. If ``moto`` is not
    installed, leave TILED_TEST_BUCKET unset and those tests will skip.

    An ephemeral port (``port=0``) is used so each pytest-xdist worker gets its
    own server without collisions.
    """
    if os.getenv("TILED_TEST_BUCKET"):
        yield
        return
    try:
        from moto.server import ThreadedMotoServer
    except ImportError:
        yield
        return

    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    host, port = server.get_host_and_port()
    # moto accepts any credentials; use placeholder values.
    os.environ["TILED_TEST_BUCKET"] = (
        f"http://bucketadmin:bucketadmin@{host}:{port}/buck"
    )
    try:
        yield
    finally:
        del os.environ["TILED_TEST_BUCKET"]
        server.stop()


@pytest.fixture(autouse=True, scope="module")
def reset_settings_module():
    """
    Clear the cached Settings before module-scoped fixtures run.

    Without this, a previous module's build_app() can mutate the cached
    Settings singleton (e.g. setting database_settings.uri to a postgres URI),
    and module-scoped fixtures in the next module will see stale values
    because function-scoped cleanup hasn't run yet.  This is critical under
    pytest-xdist where multiple modules share a worker process.
    """
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@pytest.fixture(autouse=True)
def reset_settings():
    """
    Reset the FastAPI Settings.

    Fast API uses a global singleton for Settings.  It is difficult to get
    around this, so our best option is to reset it.
    """
    get_settings.cache_clear()
    yield


@pytest.fixture(autouse=True)
def restore_tiled_loggers():
    """
    Undo the changes that a test makes to the "tiled" loggers.

    Logging configuration is global to the process. A server started with the
    logging configuration of Tiled, as `SimpleTiledServer` does, gives the
    "tiled" logger handlers of its own and stops it from propagating. A later
    test on the same worker would then find no "tiled" records in `caplog`.
    """

    def own_handlers(logger):
        # pytest attaches handlers of its own and removes them itself.
        return [
            h for h in logger.handlers if not type(h).__module__.startswith("_pytest.")
        ]

    logging.getLogger("tiled")  # so that the logger exists
    saved = [
        (logger, logger.level, logger.propagate, logger.disabled, own_handlers(logger))
        for name, logger in list(logging.root.manager.loggerDict.items())
        if name.split(".")[0] == "tiled" and isinstance(logger, logging.Logger)
    ]
    yield
    for logger, level, propagate, disabled, handlers in saved:
        logger.setLevel(level)
        logger.propagate = propagate
        logger.disabled = disabled
        for handler in own_handlers(logger):
            if handler not in handlers:
                logger.removeHandler(handler)
                handler.close()
        for handler in handlers:
            if handler not in logger.handlers:
                logger.addHandler(handler)


@pytest.fixture(autouse=True)
def set_tiled_cache_dir():
    """
    Use a tmpdir instead of ~/.cache/tiled/tokens
    """
    # Do not use tempdir pytest fixture because it would use the same tmpdir
    # as the one used by the test, and mix the files up.
    # Windows will not remove the directory while the http_response_cache.db
    # is still open. It is closed by transport shutdown, but not all tests
    # correctly shut down the transport. This is probably related to the
    # thread-leaking issue.
    with tempfile.TemporaryDirectory(
        ignore_cleanup_errors=sys.platform.startswith("win")
    ) as tmpdir:
        os.environ["TILED_CACHE_DIR"] = str(tmpdir)
        yield
        del os.environ["TILED_CACHE_DIR"]


@pytest.fixture(scope="function")
def buffer():
    "Generate a temporary buffer for testing file export + re-import."
    with io.BytesIO() as buffer:
        yield buffer


@pytest.fixture(scope="function")
def buffer_factory():
    buffers = []

    def _buffer():
        buf = io.BytesIO()
        buffers.append(buf)
        return buf

    yield _buffer

    for buf in buffers:
        buf.close()


@pytest.fixture
def tmp_profiles_dir():
    """
    Use a tmpdir instead of ~/.config/tiled/profiles
    """
    # Do not use tempdir pytest fixture because it would use the same tmpdir
    # as the one used by the test, and mix the files up.
    with tempfile.TemporaryDirectory() as tmpdir:
        original = profiles.paths
        profiles.paths.clear()
        profiles.paths.extend([Path(tmpdir)])
        profiles.load_profiles.cache_clear()
        yield
        profiles.paths.clear()
        profiles.paths.extend(original)


@pytest.fixture
def enter_username_password():
    """
    DEPRECATED: Use the normal (non-fixture) context manager in .utils.
    """
    return utils_enter_uname_passwd


@pytest.fixture(scope="module")
def tmpdir_module(request, tmpdir_factory):
    """A tmpdir fixture for the module scope. Persists throughout the module."""
    # Source: https://stackoverflow.com/a/31889843
    return tmpdir_factory.mktemp(request.module.__name__)


# Use this with pytest --log-cli-level=25 option.
if os.getenv("TILED_DEBUG_LEAKED_THREADS"):
    import logging
    import threading
    import time

    def poll_enumerate():
        logger = logging.getLogger(__name__)
        msg_level = int(logging.INFO + logging.WARNING) // 2
        while True:
            time.sleep(1)
            logger.log(msg_level, "THREAD COUNT = %d", len(threading.enumerate()))

    thread = threading.Thread(target=poll_enumerate, daemon=True)
    thread.start()


# To test with postgres, start a container like:
#
# docker run --name tiled-test-postgres -p 5432:5432 -e POSTGRES_PASSWORD=secret -d docker.io/postgres:16
# and set this env var like:
#
# TILED_TEST_POSTGRESQL_URI=postgresql://postgres:secret@localhost:5432

TILED_TEST_POSTGRESQL_URI = os.getenv("TILED_TEST_POSTGRESQL_URI")


@pytest_asyncio.fixture
async def sqlite_uri(tmp_path: Path):
    yield f"sqlite:///{tmp_path}/tiled.sqlite"


@pytest_asyncio.fixture(scope="function")
async def duckdb_uri(tmp_path: Path):
    yield f"duckdb:///{tmp_path}/tiled.duckdb"


@pytest_asyncio.fixture
async def postgres_uri():
    if not TILED_TEST_POSTGRESQL_URI:
        raise pytest.skip("No TILED_TEST_POSTGRESQL_URI configured")
    async with temp_postgres(TILED_TEST_POSTGRESQL_URI) as uri_with_database:
        yield uri_with_database


@pytest.fixture(scope="module")
def duckdb_uri_module(tmpdir_module):
    "URI of a DuckDB database file shared by all tests in the module."
    return f"duckdb:///{tmpdir_module / 'tiled.duckdb'}"


@pytest.fixture(scope="module")
def postgres_uri_module():
    "URI of a fresh PostgreSQL database shared by all tests in the module."
    if not TILED_TEST_POSTGRESQL_URI:
        raise pytest.skip("No TILED_TEST_POSTGRESQL_URI configured")
    with temp_postgres_sync(TILED_TEST_POSTGRESQL_URI) as uri_with_database:
        yield uri_with_database


@pytest.fixture(params=["sqlite_uri", "postgres_uri"])
def sqlite_or_postgres_uri(request):
    yield request.getfixturevalue(request.param)


@pytest.fixture(params=["sqlite_uri", "duckdb_uri", "postgres_uri"])
def sql_storage_uri(request):
    yield request.getfixturevalue(request.param)


@pytest_asyncio.fixture
async def postgresql_catalog_adapter(request, tmpdir):
    """
    Catalog adapter instance backed by PostgreSQL

    Note that startup() and shutdown() are not called, and must be run
    either manually (as in the fixture 'a') or via the app (as in the fixture 'client').
    """
    if not TILED_TEST_POSTGRESQL_URI:
        raise pytest.skip("No TILED_TEST_POSTGRESQL_URI configured")
    # Create temporary database.
    async with temp_postgres(TILED_TEST_POSTGRESQL_URI) as uri_with_database_name:
        # Build a catalog adapter on it, and initialize the database.
        yield from_uri(
            uri_with_database_name,
            writable_storage=str(tmpdir),
            init_if_not_exists=True,
        )


@pytest_asyncio.fixture
async def postgresql_with_example_data_adapter(request, tmpdir):
    """
    Adapter instance

    Note that startup() and shutdown() are not called, and must be run
    either manually (as in the fixture 'a') or via the app (as in the fixture 'client').
    """
    if not TILED_TEST_POSTGRESQL_URI:
        raise pytest.skip("No TILED_TEST_POSTGRESQL_URI configured")
    DATABASE_NAME = "tiled-example-data"
    uri = TILED_TEST_POSTGRESQL_URI
    if uri.endswith("/"):
        uri = uri[:-1]
    uri_with_database_name = f"{uri}/{DATABASE_NAME}"
    engine = create_async_engine(ensure_specified_sql_driver(uri_with_database_name))
    try:
        async with engine.connect():
            pass
    except asyncpg.exceptions.InvalidCatalogNameError:
        raise pytest.skip(
            f"PostgreSQL instance contains no database named {DATABASE_NAME!r}"
        )
    adapter = from_uri(
        uri_with_database_name,
        writable_storage=str(tmpdir),
    )
    yield adapter


@pytest_asyncio.fixture
async def sqlite_catalog_adapter(request, tmpdir):
    """
    Catalog adapter instance backed by SQLite (in memory)

    Note that startup() and shutdown() are not called, and must be run
    either manually (as in the fixture 'a') or via the app (as in the fixture 'client').
    """
    yield in_memory(writable_storage=str(tmpdir))


@pytest_asyncio.fixture
async def sqlite_with_example_data_adapter(request, tmpdir):
    """
    Adapter instance

    Note that startup() and shutdown() are not called, and must be run
    either manually (as in the fixture 'a') or via the app (as in the fixture 'client').
    """
    SQLITE_DATABASE_PATH = Path("./tiled_test_db_sqlite.db")
    if not SQLITE_DATABASE_PATH.is_file():
        raise pytest.skip(f"Could not find {SQLITE_DATABASE_PATH}")
    adapter = from_uri(
        f"sqlite:///{SQLITE_DATABASE_PATH}",
        writable_storage=str(tmpdir),
    )
    yield adapter


@pytest.fixture(params=["sqlite_catalog_adapter", "postgresql_catalog_adapter"])
def catalog_adapter(request):
    """
    Catalog adapter instance

    Note that startup() and shutdown() are not called, and must be run
    either manually (as in the fixture 'a') or via the app (as in the fixture 'client').
    """
    yield request.getfixturevalue(request.param)


@pytest.fixture(scope="module", params=["sqlite", "postgresql"])
def catalog_adapter_module(request, tmpdir_module):
    """
    Catalog adapter on a fresh database, shared by all tests in the module.

    Building a server (and, for PostgreSQL, a database) is expensive, so
    prefer this over the function-scoped `catalog_adapter` when the tests do
    not need a pristine catalog. The tests in a module then share one
    catalog: each must write under keys of its own and must not assume that
    the catalog contains only what it created itself.

    Note that startup() and shutdown() are not called, and must be run
    either manually or via the app (as in `Context.from_app(build_app(...))`).
    """
    if request.param == "sqlite":
        return in_memory(writable_storage=str(tmpdir_module / "sqlite"))
    else:
        return from_uri(
            request.getfixturevalue("postgres_uri_module"),
            writable_storage=str(tmpdir_module / "postgresql"),
            init_if_not_exists=True,
        )


@pytest.fixture(
    params=["sqlite_with_example_data_adapter", "postgresql_with_example_data_adapter"]
)
def example_data_adapter(request):
    """
    Adapter instance

    Note that startup() and shutdown() are not called, and must be run
    either manually (as in the fixture 'a') or via the app (as in the fixture 'client').
    """
    yield request.getfixturevalue(request.param)


@pytest.fixture(scope="module")
def set_and_deplete(request: pytest.FixtureRequest):
    "Initial values must all be removed or else calling tests fail"
    values = set(request.param)
    yield values
    assert not values


@pytest.fixture
def url_limit(request: pytest.FixtureRequest):
    """Adjust the URL length limit for the client's GET requests.

    Data will be fetched by GET requests when the URL_CHARACTER_LIMIT is long,
    and by equivalent POST requests when the URL_CHARACTER_LIMIT is short.
    """
    URL_CHARACTER_LIMIT = int(request.param)
    PREVIOUS_LIMIT = RequestDraft.URL_CHARACTER_LIMIT
    # Temporarily adjust the URL length limit to change client behavior.
    RequestDraft.URL_CHARACTER_LIMIT = URL_CHARACTER_LIMIT
    yield
    # Then restore the original value.
    RequestDraft.URL_CHARACTER_LIMIT = PREVIOUS_LIMIT


@pytest.fixture
def redis_key_prefix():
    """A Redis key prefix unique to this test.

    Each test builds a fresh catalog, so node IDs (and therefore Redis keys and
    pub/sub channels) repeat across tests. A unique prefix keeps tests that run
    at the same time on different xdist workers apart.
    """
    # "test-" marks keys left behind if teardown does not run; the random part
    # is short enough to type when inspecting Redis by hand.
    return f"test-{secrets.token_hex(4)}:"


@pytest.fixture
def redis_uri(redis_key_prefix):
    if uri := os.getenv("TILED_TEST_REDIS"):
        import redis

        yield uri
        # Delete only this test's keys; other tests may be using the server.
        client = redis.from_url(uri, socket_timeout=10, socket_connect_timeout=30)
        with client:
            keys = list(client.scan_iter(match=f"{redis_key_prefix}*"))
            if keys:
                client.delete(*keys)
    else:
        raise pytest.skip("No TILED_TEST_REDIS configured")


# Signing keys for test JWTs. PyJWT warns about HMAC keys shorter than the
# 32 bytes that RFC 7518 recommends for HS256, so these are at least that long.
TOY_SECRET_KEY = "toy-secret-key-for-tests-0123456789"
TOY_NEW_SECRET_KEY = "toy-new-secret-key-for-tests-0123456789"

# Shared authentication config for tests that need multi-user JWT auth.
# Uses the toy DictionaryAuthenticator with alice/bob users.
TOY_AUTHENTICATION = {
    "secret_keys": [TOY_SECRET_KEY],
    "providers": [
        {
            "provider": "toy",
            "authenticator": "tiled.authenticators:DictionaryAuthenticator",
            "args": {
                "users_to_passwords": {"alice": "secret1", "bob": "secret2"},
            },
        }
    ],
}


def init_auth_database(tmpdir):
    """Initialize an auth database and return its URI."""
    database_uri = f"sqlite:///{tmpdir / 'auth.db'}"
    initialize_authn_database(database_uri)
    return database_uri


def build_test_app(tmpdir, redis_uri, redis_key_prefix, public=False):
    tree = from_uri(
        "sqlite:///:memory:",
        writable_storage=[
            ensure_uri(tmpdir / "data"),
            f"duckdb:///{tmpdir / 'data.duckdb'}",
        ],
        readable_storage=[Path(tempfile.gettempdir()).resolve()],
        init_if_not_exists=True,
        # This uses shorter defaults than the production defaults. Nothing in
        # the test suite should be going on for more than ten minutes.
        cache_config={
            "uri": redis_uri,
            "key_prefix": redis_key_prefix,
            "data_ttl": 600,  # 10 minutes
            "seq_ttl": 600,  # 10 minutes
            "socket_timeout": 600,  # 10 minutes
            "socket_connect_timeout": 10,
        },
    )
    app = build_app(
        tree,
        authentication=Authentication(
            single_user_api_key="secret",
            allow_anonymous_access=public,
        ),
    )
    return app


@pytest.fixture(scope="function")
def tiled_websocket_context(tmpdir, redis_uri, redis_key_prefix):
    """Fixture that provides a Tiled context with websocket support."""
    app = build_test_app(tmpdir, redis_uri, redis_key_prefix, public=False)
    with Context.from_app(app) as context:
        yield context


@pytest.fixture(scope="function")
def tiled_websocket_context_public(tmpdir, redis_uri, redis_key_prefix):
    """Fixture that provides a Tiled context with websocket support."""
    app = build_test_app(tmpdir, redis_uri, redis_key_prefix, public=True)
    with Context.from_app(app) as context:
        yield context


@pytest.fixture(scope="function")
def tiled_websocket_context_multiuser(
    tmpdir, redis_uri, redis_key_prefix, enter_username_password
):
    """Fixture that provides a multi-user Tiled context with JWT auth and websocket support.

    Logs in as 'alice' during setup so that context.tokens and from_context()
    work without additional login steps in the test.
    """
    from tiled.server.app import build_app_from_config

    database_uri = init_auth_database(tmpdir)
    config = {
        "authentication": TOY_AUTHENTICATION,
        "database": {"uri": database_uri},
        "trees": [
            {
                "tree": "catalog",
                "path": "/",
                "args": {
                    "uri": "sqlite:///:memory:",
                    "writable_storage": [str(tmpdir / "data")],
                    "init_if_not_exists": True,
                },
            },
        ],
        "streaming_cache": {
            "uri": redis_uri,
            "key_prefix": redis_key_prefix,
            "data_ttl": 600,
            "seq_ttl": 600,
            "socket_timeout": 600,
            "socket_connect_timeout": 10,
        },
    }
    app = build_app_from_config(config)
    with Context.from_app(app) as context:
        with enter_username_password("alice", "secret1"):
            from_context(context)  # triggers login, caches tokens
        yield context


@pytest.fixture
def base_url() -> str:
    return "https://example.com/realms/example"


@pytest.fixture
def well_known_response(base_url: str) -> dict[str, Any]:
    return {
        "id_token_signing_alg_values_supported": ["RS256"],
        "issuer": base_url,
        "jwks_uri": f"{base_url}protocol/openid-connect/certs",
        "authorization_endpoint": f"{base_url}protocol/openid-connect/auth",
        "token_endpoint": f"{base_url}protocol/openid-connect/token",
        "device_authorization_endpoint": f"{base_url}protocol/openid-connect/auth/device",
        "end_session_endpoint": f"{base_url}protocol/openid-connect/logout",
    }
