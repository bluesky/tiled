import pytest
import pytest_asyncio
import stamina

from tiled.catalog import in_memory
from tiled.client import Context, from_context
from tiled.client.aio import from_app as aio_from_app
from tiled.server.app import build_app
from tiled.utils import ensure_uri


def build_writable_app(tmp_path):
    """An in-process Tiled app with writable file and SQL (appendable-table) storage.

    The catalog is a named in-memory database. In-memory catalogs without a
    name share one database, and an app drops it when it shuts down.
    """
    catalog = in_memory(
        named_memory=tmp_path.name,
        writable_storage=[
            ensure_uri(tmp_path / "data"),
            f"duckdb:///{tmp_path / 'data.duckdb'}",
        ],
    )
    return build_app(catalog)


@pytest.fixture(scope="module")
def app(tmp_path_factory):
    """The app that the asynchronous client of a module connects to.

    The app owns stateful async machinery (the catalog's aiosqlite connection
    and its locks) that must be used from one event loop only. It is shared
    per module for speed, so every async test and fixture in the consuming
    modules must run on the module-scoped event loop (loop_scope="module");
    with per-test loops, tests fail intermittently with "... is bound to a
    different event loop" once two tests contend the same lock. For the same
    reason the synchronous client, which serves an app from a thread of its
    own, connects to a separate app (`sync_app`).
    """
    return build_writable_app(tmp_path_factory.mktemp("aio_app"))


@pytest_asyncio.fixture(loop_scope="module")
async def aclient(app):
    "An asynchronous client connected to `app` (driving the app's lifespan)."
    client = await aio_from_app(app)
    async with client.context:
        yield client


@pytest.fixture(scope="module")
def sync_app(tmp_path_factory):
    "The app that the synchronous client of a module connects to."
    return build_writable_app(tmp_path_factory.mktemp("sync_app"))


@pytest.fixture
def sync_client(sync_app):
    "A synchronous client connected to `sync_app` (driving the app's lifespan)."
    with Context.from_app(sync_app) as context:
        yield from_context(context)


@pytest.fixture
def retries_enabled():
    "Enable stamina retries (disabled in `tests/conftest.py`) without backoff."
    stamina.set_active(True)
    try:
        with stamina.set_testing(True, attempts=3):
            yield
    finally:
        stamina.set_active(False)
