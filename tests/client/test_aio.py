"""Tests for the asynchronous client (`tiled.client.aio`).

These tests run the async client against an in-process ASGI app (with its
lifespan driven by `AsyncContext.from_app`). The tests that connect over
HTTP run a server in a thread.
"""

import asyncio
import contextlib
import gc
import logging
import pickle
import warnings

import dask.array
import dask.dataframe
import httpx2 as httpx
import numpy
import pandas
import pytest
import xarray

from tiled.adapters.mapping import MapAdapter
from tiled.adapters.xarray import DatasetAdapter
from tiled.client._protocol.request import RequestDraft, RetryPolicy
from tiled.client.aio import AsyncContext, from_app, from_uri
from tiled.client.aio import context as aio_context
from tiled.client.aio.array import AsyncArrayClient
from tiled.client.aio.constructors import from_context as aio_from_context
from tiled.client.aio.container import AsyncCompositeClient, AsyncContainer
from tiled.client.aio.context import IN_PROCESS_APP_URI
from tiled.client.context import USER_AGENT
from tiled.client.decoders import SUPPORTED_DECODERS
from tiled.client.logger import record_history
from tiled.client.utils import ClientError, UnknownStructureFamily
from tiled.queries import Key
from tiled.server import SimpleTiledServer
from tiled.server.app import build_app

from ..utils import http_status_error as http_error

# The app fixture is shared per module, so every test must use the
# module-scoped event loop (see conftest).
pytestmark = pytest.mark.asyncio(loop_scope="module")

rng = numpy.random.default_rng(12345)


async def test_connect_and_server_info(app):
    context = await AsyncContext.from_app(app)
    async with context:
        assert context.server_info is not None
        assert context.server_info.library_version


async def test_context_not_picklable(aclient):
    with pytest.raises(TypeError):
        pickle.dumps(aclient.context)


async def test_array_split_read_is_concurrent(aclient, monkeypatch):
    expected = rng.random(1000)
    await aclient.write_array(expected, key="large")
    ac = await aclient.lookup("large")
    # Force a multi-request read, split along chunk boundaries.
    monkeypatch.setattr(AsyncArrayClient, "RESPONSE_BYTESIZE_LIMIT", 800)

    # Count the requests, and how many are in flight at once.
    in_flight = peak = total = 0
    real_request = aclient.context.http_client.request

    async def counting_request(*args, **kwargs):
        nonlocal in_flight, peak, total
        total += 1
        in_flight += 1
        peak = max(peak, in_flight)
        try:
            return await real_request(*args, **kwargs)
        finally:
            in_flight -= 1

    monkeypatch.setattr(aclient.context.http_client, "request", counting_request)
    actual = await ac.read()
    numpy.testing.assert_array_equal(actual, expected)
    assert total > 1  # the read was split
    assert peak > 1  # and the parts were fetched concurrently


async def test_read_returns_a_writeable_array(aclient, monkeypatch):
    await aclient.write_array(numpy.arange(100.0), key="writeable")
    ac = await aclient.lookup("writeable")
    # One request, then several: the result is writeable either way.
    assert (await ac.read()).flags.writeable
    monkeypatch.setattr(AsyncArrayClient, "RESPONSE_BYTESIZE_LIMIT", 200)
    assert (await ac.read()).flags.writeable


async def test_zero_size_read_makes_no_request(aclient, monkeypatch):
    # NB: a zero-size array cannot currently be *created* on zarr-backed
    # storage (zarr >= 3.3 rejects zero-size chunks), so one is produced
    # here by slicing a normal array down to zero.
    await aclient.write_array(rng.random((3, 5)), key="sliced_to_zero")
    ac = await aclient.lookup("sliced_to_zero")
    sent = []
    real_send = aclient.context.send

    async def counting_send(draft):
        sent.append(draft)
        return await real_send(draft)

    monkeypatch.setattr(aclient.context, "send", counting_send)
    actual = await ac.read(numpy.s_[0:0, :])
    assert actual.shape == (0, 5)
    assert actual.size == 0
    assert sent == []  # the empty result was constructed locally


async def test_container_iteration_and_len(aclient):
    container = await aclient.create_container("contents")
    for i in range(3):
        await container.write_array(numpy.arange(i + 1), key=f"x{i}")
    node = await aclient.lookup("contents")
    assert await node.len() == 3
    assert [key async for key in node] == ["x0", "x1", "x2"]
    items = {key: value async for key, value in node.items()}
    assert set(items) == {"x0", "x1", "x2"}
    numpy.testing.assert_array_equal(await items["x2"].read(), numpy.arange(3))
    values = [value async for value in node.values()]
    assert [value.item["id"] for value in values] == ["x0", "x1", "x2"]
    # The same, one entry per page, exercising the pagination loop.
    assert [key async for key in node.keys(page_size=1)] == ["x0", "x1", "x2"]
    assert {key async for key, _ in node.items(page_size=1)} == {"x0", "x1", "x2"}
    # Nested lookup, with slash-collapsing semantics.
    nested = await aclient.lookup("contents/x1")
    numpy.testing.assert_array_equal(await nested.read(), numpy.arange(2))
    # A client for an inner node can also be constructed directly.
    inner = await aio_from_context(aclient.context, node_path_parts=["contents"])
    assert [key async for key in inner] == ["x0", "x1", "x2"]


async def test_lookup_missing_key_raises_keyerror(aclient):
    with pytest.raises(KeyError):
        await aclient.lookup("does-not-exist")
    assert await aclient.get("does-not-exist") is None
    # The default is positional or by keyword, as in `Mapping.get`.
    assert await aclient.get("does-not-exist", "default") == "default"
    assert await aclient.get("does-not-exist", default="default") == "default"
    with pytest.raises(TypeError):
        await aclient.lookup(5)


async def test_get_accepts_a_tuple_of_keys(aclient):
    container = await aclient.create_container("nested")
    await container.write_array(numpy.arange(3), key="x")
    for key in [("nested", "x"), "nested/x"]:
        node = await aclient.get(key)
        numpy.testing.assert_array_equal(await node.read(), numpy.arange(3))
    assert await aclient.get(("nested", "missing"), "default") == "default"


async def test_get_does_not_hide_an_unknown_structure_family(aclient):
    await aclient.write_array(numpy.arange(3), key="unregistered")
    # A registry without a client for arrays: the entry exists, so `get`
    # must not report it as missing.
    partial = aclient.new_variation(structure_clients={"container": AsyncContainer})
    with pytest.raises(UnknownStructureFamily):
        await partial.get("unregistered", "default")


@pytest.mark.parametrize(
    "name, key", [("hash", "run#1"), ("query", "a?b=c"), ("space", "a b")]
)
async def test_keys_with_url_characters(aclient, name, key):
    container = await aclient.create_container(f"url-keys-{name}")
    # Decoys: unencoded, "#" and "?" would cut the key short.
    await container.write_array(numpy.zeros(2), key="run")
    await container.write_array(numpy.zeros(2), key="a")
    await container.write_array(numpy.ones(3), key=key)
    node = await container.lookup(key)
    assert node.item["id"] == key
    numpy.testing.assert_array_equal(await node.read(), numpy.ones(3))
    direct = await aio_from_context(
        aclient.context, node_path_parts=[f"url-keys-{name}", key]
    )
    assert direct.item["id"] == key
    await container.delete_contents(key, external_only=False)
    assert sorted([k async for k in container]) == ["a", "run"]


async def test_concurrent_reads(aclient):
    expected = rng.random((4, 4))
    for i in range(5):
        await aclient.write_array(expected + i, key=f"gather{i}")
    nodes = await asyncio.gather(*(aclient.lookup(f"gather{i}") for i in range(5)))
    arrays = await asyncio.gather(*(node.read() for node in nodes))
    for i, actual in enumerate(arrays):
        numpy.testing.assert_array_equal(actual, expected + i)


async def test_container_new_variation_preserves_search_state(aclient):
    await aclient.create_container("variation")
    node = await aclient.lookup("variation")
    sorted_node = node.new_variation(sorting=[("color", -1)])
    assert sorted_node._sorting == [("color", -1)]
    # Further variations (e.g. by include_data_sources) carry the search
    # state along rather than resetting it.
    variation = sorted_node.new_variation(include_data_sources=True)
    assert variation._sorting == [("color", -1)]
    assert variation._include_data_sources is True
    refreshed = await sorted_node.include_data_sources()
    assert refreshed._sorting == [("color", -1)]


async def test_queried_container(aclient):
    container = await aclient.create_container("queried")
    await container.write_array(numpy.arange(2), key="r", metadata={"color": "red"})
    await container.write_array(numpy.arange(3), key="b", metadata={"color": "blue"})
    node = await aclient.lookup("queried")
    reds = node.search(Key("color") == "red")
    # Multi-page iteration under a non-default sort exercises the offset
    # pagination scheme (the server issues cursors only for the default sort).
    by_color = node.sort(("color", 1))
    assert [key async for key in by_color.keys(page_size=1)] == ["b", "r"]
    # A lookup under queries takes the search-based path: it resolves keys
    # in the filtered results only.
    found = await reds.lookup("r")
    numpy.testing.assert_array_equal(await found.read(), numpy.arange(2))
    with pytest.raises(KeyError):
        await reds.lookup("b")  # exists, but filtered out
    assert await reds.get("b") is None


async def test_queried_container_nested_lookup(aclient):
    container = await aclient.create_container("queried_nested")
    inner = await container.create_container("box", metadata={"color": "red"})
    await inner.write_array(numpy.arange(4), key="x")
    await container.write_table(
        pandas.DataFrame({"a": [1, 2]}), key="tab", metadata={"color": "red"}
    )
    reds = container.new_variation(queries=[Key("color") == "red"])
    # The first key is looked up among the search results; the rest of the
    # path is resolved below it, whatever kind of node it is.
    found = await reds.lookup("box", "x")
    numpy.testing.assert_array_equal(await found.read(), numpy.arange(4))
    column = await reds.lookup("tab", "a")
    numpy.testing.assert_array_equal(await column.read(), [1, 2])
    # A path that does not exist is a missing key, not an AttributeError.
    with pytest.raises(KeyError):
        await reds.lookup("box", "x", "deeper")
    assert await reds.get(("box", "missing")) is None


async def test_data_sources_and_asset_manifest(aclient):
    await aclient.write_array(numpy.arange(3), key="sourced")
    node = await aclient.lookup("sourced")
    assert node.item["attributes"].get("data_sources") is None
    data_sources = await node.data_sources()
    assert len(data_sources) == 1
    manifest = await node.asset_manifest(data_sources)
    (asset,) = data_sources[0].assets
    # The array is stored as a directory (zarr). A directory asset maps to
    # the list of the relative paths of its contents.
    assert asset.is_directory
    assert set(manifest) == {asset.id}
    assert manifest[asset.id]


@pytest.mark.parametrize("shape", [(1000,), (40, 30)])
async def test_write_array_chunked_fan_out(aclient, monkeypatch, shape):
    # Force splitting into chunk-sized uploads. The 2-D case exercises
    # multi-dimensional block slicing (non-contiguous middle blocks).
    monkeypatch.setattr(AsyncContainer, "_SUGGESTED_MAX_UPLOAD_SIZE", 800)
    expected = rng.random(shape)
    ac = await aclient.write_array(expected, key=f"chunked-{len(shape)}d")
    assert sum(len(dim) for dim in ac.chunks) > len(shape)  # indeed fanned out
    numpy.testing.assert_array_equal(await ac.read(), expected)


async def test_write_lazy_array(aclient, monkeypatch):
    # A dask array is computed chunk by chunk as it is uploaded.
    monkeypatch.setattr(AsyncContainer, "_SUGGESTED_MAX_UPLOAD_SIZE", 800)
    expected = numpy.arange(1000.0)
    for name, chunks in {"lazy-one-chunk": 1000, "lazy-chunked": 100}.items():
        lazy = dask.array.from_array(expected, chunks=chunks)
        ac = await aclient.write_array(lazy, key=name)
        numpy.testing.assert_array_equal(await ac.read(), expected)


async def test_write_table_refuses_a_dask_dataframe(aclient):
    lazy = dask.dataframe.from_pandas(pandas.DataFrame({"a": [1, 2]}), npartitions=2)
    with pytest.raises(TypeError, match="dask"):
        await aclient.write_table(lazy, key="lazy-table")
    # It is refused before the node is created.
    assert await aclient.get("lazy-table") is None


async def test_composite_lists_its_parts_and_refuses_new_ones(aclient):
    composite = await aclient.create_container("composite", specs=["composite"])
    assert isinstance(composite, AsyncCompositeClient)
    # A composite constrains its parts, and only the synchronous client
    # checks the constraints, so the async client does not write into one.
    with pytest.raises(NotImplementedError):
        await composite.write_array(numpy.arange(3), key="arr")
    assert await composite.len() == 0

    # Parts written by other means are listed and read as they are.
    plain = AsyncContainer(
        composite.context,
        item=composite.item,
        structure_clients=composite.structure_clients,
    )
    await plain.write_array(numpy.arange(3), key="arr")
    assert [key async for key in composite] == ["arr"]
    part = await composite.lookup("arr")
    numpy.testing.assert_array_equal(await part.read(), numpy.arange(3))
    # An existing part can be deleted, like any node.
    await composite.delete_contents("arr", external_only=False)
    assert await composite.len() == 0


async def test_inlined_contents_cost_no_requests():
    # The server sends the variables of an xarray dataset in-line with the
    # dataset's own item.
    dataset = xarray.Dataset(
        {"temperature": ("time", numpy.arange(3.0))},
        coords={"time": numpy.arange(3)},
    )
    tree = MapAdapter({"dataset": DatasetAdapter.from_dataset(dataset)})
    client = await from_app(build_app(tree))
    async with client.context:
        node = await client.lookup("dataset")
        with record_history() as history:
            assert await node.len() == 2
            assert sorted([key async for key in node]) == ["temperature", "time"]
            items = {key: value async for key, value in node.items()}
            variable = await node.lookup("temperature")
        assert history.requests == []
        assert variable.item == items["temperature"].item
        numpy.testing.assert_array_equal(await variable.read(), numpy.arange(3.0))
        # Inlined contents are not filtered, so a query is answered by the
        # server, for the length as for the keys.
        queried = node.search(Key("no_such_key") == 1)
        assert await queried.len() == 0
        assert [key async for key in queried] == []


async def test_requests_are_reported_to_the_client_logger(aclient, caplog):
    with record_history() as history:
        with caplog.at_level(logging.DEBUG, logger="tiled.client"):
            await aclient.len()
    (request,) = history.requests
    (response,) = history.responses
    assert request.method == "GET"
    assert response.status_code == 200
    # `tiled.client.show_logs()` displays one line per request and response.
    messages = [record.getMessage() for record in caplog.records]
    assert any(message.startswith("->") and "GET" in message for message in messages)
    assert any(message.startswith("<-") and "200" in message for message in messages)


@pytest.mark.parametrize("page_size", [0, -1])
async def test_page_size_must_be_positive(aclient, page_size):
    # A page of no entries would never reach the end of the listing.
    with pytest.raises(ValueError, match="page_size"):
        [key async for key in aclient.keys(page_size=page_size)]
    results = aclient.search_deep(Key("color") == "red")
    with pytest.raises(ValueError, match="page_size"):
        [key async for key in results.keys(page_size=page_size)]


async def test_len_after_delete_contents(aclient):
    container = await aclient.create_container("emptied")
    for i in range(3):
        await container.create_container(f"c{i}")
    assert await container.len() == 3
    # Listing the keys to delete caches a count; it must not outlive them.
    await container.delete_contents(external_only=False)
    assert await container.len() == 0


async def test_client_classes_are_exported_lazily():
    import tiled.client.aio

    assert tiled.client.aio.AsyncContainer is AsyncContainer
    assert tiled.client.aio.AsyncArrayClient is AsyncArrayClient
    with pytest.raises(AttributeError):
        tiled.client.aio.NoSuchClient
    # A star import, or a tool that lists the module, imports no client class.
    assert not any(name.startswith("Async") for name in tiled.client.aio.__all__[1:])


@pytest.mark.parametrize(
    "uri, api_key, environment, expected",
    [
        ("http://example.org/api/v1?api_key=in-uri", None, None, "in-uri"),
        ("http://example.org/api/v1", "given", None, "given"),
        ("http://example.org/api/v1", None, "in-env", "in-env"),
        ("http://example.org/api/v1", "given", "in-env", "given"),
        ("http://example.org/api/v1", None, None, None),
    ],
    ids=["uri", "keyword", "environment", "keyword-over-environment", "none"],
)
async def test_api_key_sources(monkeypatch, uri, api_key, environment, expected):
    if environment is None:
        monkeypatch.delenv("TILED_API_KEY", raising=False)
    else:
        monkeypatch.setenv("TILED_API_KEY", environment)
    async with AsyncContext(uri, api_key=api_key) as context:
        authorization = context.http_client.headers.get("authorization")
        assert authorization == (None if expected is None else f"Apikey {expected}")
        # The key never stays in the URI.
        assert str(context.api_uri) == "http://example.org/api/v1/"


async def test_default_headers_and_proxies_match_the_sync_client(monkeypatch):
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    async with AsyncContext("http://example.org/api/v1") as context:
        headers = context.http_client.headers
        assert headers["user-agent"] == USER_AGENT
        # Every encoding that the client can decode is offered (e.g. blosc2,
        # when it is installed).
        offered = {
            encoding.strip() for encoding in headers["accept-encoding"].split(",")
        }
        assert offered == set(SUPPORTED_DECODERS) - {"identity"}
        # The proxy settings of the environment are honored.
        assert any(
            pattern.pattern.startswith("http://")
            for pattern in context.http_client._mounts
        )


async def test_retries_are_logged(aclient, monkeypatch, retries_enabled, caplog):
    context = aclient.context
    real_send_once = context._send_once
    attempts = 0

    async def fail_once(draft):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise httpx.ConnectError("unsent")
        return await real_send_once(draft)

    monkeypatch.setattr(context, "_send_once", fail_once)
    with caplog.at_level(logging.DEBUG, logger="tiled.client"):
        await context.send(RequestDraft("GET", str(context.api_uri)))
    assert "Attempt 1 failed" in caplog.text
    assert "Retrying (attempt 2)" in caplog.text


async def test_invalid_arguments_are_rejected_before_any_request(aclient, monkeypatch):
    async def no_probe(uri, timeout):
        raise AssertionError("The server must not be contacted.")

    monkeypatch.setattr(aio_context, "_prefer_https", no_probe)
    uri = "http://example.org/api/v1?api_key=in-uri"
    with pytest.raises(ValueError, match="Pick one"):
        AsyncContext(uri, api_key="given")
    with pytest.raises(ValueError, match="Pick one"):
        await AsyncContext.connect(uri, api_key="given")
    with pytest.raises(ValueError, match="registry"):
        await from_uri("http://example.org/api/v1", structure_clients="numpy")
    with pytest.raises(ValueError, match="registry"):
        await aio_from_context(aclient.context, structure_clients="numpy")
    with pytest.raises(ValueError, match="max_connections"):
        AsyncContext("http://example.org/api/v1", max_connections=0)


@pytest.mark.parametrize(
    "location, expected",
    [
        # A server that serves HTTPS redirects plain HTTP to it.
        ("https://example.org/api/v1", "https://example.org/api/v1?api_key=secret"),
        # A redirect to another host, or to plain HTTP, is not an upgrade.
        ("https://elsewhere.org/api/v1", "http://example.org/api/v1?api_key=secret"),
        ("http://example.org/other", "http://example.org/api/v1?api_key=secret"),
        # No redirect: the server serves plain HTTP.
        (None, "http://example.org/api/v1?api_key=secret"),
    ],
    ids=["https-same-host", "other-host", "plain-http", "no-redirect"],
)
async def test_https_probe(monkeypatch, location, expected):
    probes = []

    def handler(request):
        probes.append(request)
        if location is None:
            return httpx.Response(200)
        return httpx.Response(307, headers={"location": location})

    real_async_client = httpx.AsyncClient
    monkeypatch.setattr(
        aio_context.httpx,
        "AsyncClient",
        lambda **kwargs: real_async_client(
            transport=httpx.MockTransport(handler), **kwargs
        ),
    )
    uri = httpx.URL("http://example.org/api/v1?api_key=secret")
    timeout = httpx.Timeout(5)
    assert str(await aio_context._prefer_https(uri, timeout)) == expected
    # The probe carries no credentials: neither the query nor a header.
    (probe,) = probes
    assert probe.url.query == b""
    assert "authorization" not in probe.headers


@pytest.fixture
def http_server(tmp_path):
    """A server in a thread, with an app and an event loop of its own.

    Starting the server configures logging: it gives the "tiled" logger its
    own handlers and stops it from propagating. The fixture puts the logger
    back, so that tests that run later in this process still capture its
    records.
    """
    tiled_logger = logging.getLogger("tiled")
    saved = (tiled_logger.handlers[:], tiled_logger.level, tiled_logger.propagate)
    try:
        with SimpleTiledServer(directory=tmp_path) as server:
            yield server
    finally:
        tiled_logger.handlers[:], tiled_logger.level, tiled_logger.propagate = saved


async def test_connect_over_http(http_server, monkeypatch):
    monkeypatch.delenv("TILED_API_KEY", raising=False)
    api_uri = http_server.uri.split("?")[0]  # .../api/v1
    root_uri = api_uri.removesuffix("/api/v1")

    # The server's own URI carries the API key in its query.
    client = await from_uri(http_server.uri, max_connections=3)
    async with client.context:
        assert client.context.max_connections == 3
        assert str(client.context.api_uri) == f"{api_uri}/"
        container = await client.create_container("a")
        await container.write_array(numpy.arange(5), key="b")

    # A URI may stop short of the API root, or go on to a node.
    for uri, expected_id in [
        (root_uri, ""),
        (f"{root_uri}/api", ""),
        (api_uri, ""),
        (f"{api_uri}/metadata/a", "a"),
        (f"{api_uri}/metadata/a/b", "b"),
    ]:
        client = await from_uri(uri, api_key=http_server.api_key)
        async with client.context:
            assert str(client.context.api_uri) == f"{api_uri}/"
            assert client.item["id"] == expected_id
            if expected_id == "b":
                numpy.testing.assert_array_equal(await client.read(), numpy.arange(5))

    # Without the key, the server refuses.
    with pytest.raises(ClientError):
        await from_uri(api_uri)


@pytest.mark.parametrize(
    "retry_policy, make_failure, expected_attempts",
    [
        # Idempotent: retried whether or not the server may have processed it.
        (RetryPolicy.IDEMPOTENT, lambda: httpx.ReadTimeout("lost"), 2),
        (RetryPolicy.IDEMPOTENT, lambda: httpx.ConnectError("unsent"), 2),
        (RetryPolicy.IDEMPOTENT, lambda: http_error(503), 2),
        # A rejection is final under every policy.
        (RetryPolicy.IDEMPOTENT, lambda: http_error(404), 1),
        # Not idempotent: retried only if the server cannot have processed it.
        (RetryPolicy.IF_UNPROCESSED, lambda: httpx.ReadTimeout("lost"), 1),
        (RetryPolicy.IF_UNPROCESSED, lambda: http_error(503), 1),
        (RetryPolicy.IF_UNPROCESSED, lambda: httpx.ConnectError("unsent"), 2),
        (RetryPolicy.IF_UNPROCESSED, lambda: http_error(429), 2),
        # The caller owns the retries.
        (RetryPolicy.NONE, lambda: httpx.ConnectError("unsent"), 1),
    ],
)
async def test_send_follows_the_retry_policy(
    aclient, monkeypatch, retries_enabled, retry_policy, make_failure, expected_attempts
):
    context = aclient.context
    real_send_once = context._send_once
    attempts = 0

    async def fail_once(draft):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise make_failure()
        return await real_send_once(draft)

    monkeypatch.setattr(context, "_send_once", fail_once)
    draft = RequestDraft("GET", str(context.api_uri), retry_policy=retry_policy)
    if expected_attempts == 1:
        with pytest.raises(httpx.HTTPError):
            await context.send(draft)
    else:
        assert (await context.send(draft)).status_code == 200
    assert attempts == expected_attempts


async def test_gather_bounds_concurrency_and_keeps_order():
    async with AsyncContext("http://example.org/api/v1", max_connections=3) as context:
        created = running = peak = 0

        async def job(index):
            nonlocal running, peak
            running += 1
            peak = max(peak, running)
            # Jobs are created lazily: never more than are running.
            assert created <= index + 3
            await asyncio.sleep(0.001 * (10 - index))
            running -= 1
            return index

        def jobs():
            nonlocal created
            for index in range(10):
                created += 1
                yield job(index)

        assert await context.gather(jobs()) == list(range(10))
        assert peak == 3
        assert await context.gather([]) == []


async def test_gather_cancels_the_others_when_one_fails():
    async with AsyncContext("http://example.org/api/v1", max_connections=4) as context:
        started, cancelled, finished = [], [], []

        async def job(index):
            started.append(index)
            try:
                if index == 1:
                    await asyncio.sleep(0.01)
                    raise RuntimeError("job 1 failed")
                await asyncio.sleep(10)
                finished.append(index)
            except asyncio.CancelledError:
                cancelled.append(index)
                raise

        before = asyncio.all_tasks()
        with pytest.raises(RuntimeError, match="job 1 failed"):
            await context.gather(job(index) for index in range(20))
        # The jobs that were running are cancelled, none is left behind, and
        # the rest never started.
        assert sorted(started) == [0, 1, 2, 3]
        assert sorted(cancelled) == [0, 2, 3]
        assert finished == []
        assert asyncio.all_tasks() == before


async def test_gather_starts_nothing_after_a_failure():
    async with AsyncContext("http://example.org/api/v1", max_connections=2) as context:
        started = []

        async def job(index):
            started.append(index)
            if index == 0:
                raise RuntimeError("job 0 failed")
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                # A job that suppresses its cancellation hands its slot back.
                return

        with pytest.raises(RuntimeError, match="job 0 failed"):
            await context.gather(job(index) for index in range(6))
        assert sorted(started) == [0, 1]

        # Coroutines that exist already but never run are closed. Otherwise
        # Python warns that they were never awaited.
        started.clear()
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            with pytest.raises(RuntimeError, match="job 0 failed"):
                await context.gather([job(index) for index in range(6)])
            # Let the loop drop its references to the finished workers, so
            # that the coroutines are destroyed while warnings are recorded.
            for _ in range(3):
                await asyncio.sleep(0)
                gc.collect()
        assert sorted(started) == [0, 1]
        assert not [w for w in caught if "never awaited" in str(w.message)]


async def test_send_is_bounded_by_max_connections(app, monkeypatch):
    context = AsyncContext(IN_PROCESS_APP_URI, app=app, max_connections=2)
    async with context:
        in_flight = peak = 0
        real_request = context.http_client.request

        async def counting_request(*args, **kwargs):
            nonlocal in_flight, peak
            in_flight += 1
            peak = max(peak, in_flight)
            try:
                await asyncio.sleep(0.01)
                return await real_request(*args, **kwargs)
            finally:
                in_flight -= 1

        monkeypatch.setattr(context.http_client, "request", counting_request)
        draft = RequestDraft("GET", str(context.api_uri))
        # Plain `asyncio.gather` starts all ten at once; the context holds
        # all but two back.
        await asyncio.gather(*(context.send(draft) for _ in range(10)))
        assert peak == 2


class FakeApp:
    "Just enough of an ASGI app to drive `AsyncContext.from_app`'s lifespan handling."

    def __init__(self, startup_error=None):
        self.events = []
        self.startup_error = startup_error
        self.router = self

    @contextlib.asynccontextmanager
    async def lifespan_context(self, app):
        if self.startup_error is not None:
            raise self.startup_error
        self.events.append("startup")
        yield
        self.events.append("shutdown")


async def test_aclose_exits_the_lifespan_even_if_the_http_client_fails(monkeypatch):
    app = FakeApp()
    context = AsyncContext("http://example.org/api/v1", app=app)
    context._lifespan_context = app.lifespan_context(app)
    await context._lifespan_context.__aenter__()
    real_aclose = context.http_client.aclose

    async def failing_aclose():
        await real_aclose()
        raise RuntimeError("close failed")

    monkeypatch.setattr(context.http_client, "aclose", failing_aclose)
    with pytest.raises(RuntimeError, match="close failed"):
        await context.aclose()
    assert app.events == ["startup", "shutdown"]


async def test_from_app_closes_the_client_when_startup_fails(monkeypatch):
    closed = []
    real_aclose = AsyncContext.aclose

    async def recording_aclose(self):
        closed.append(self)
        await real_aclose(self)

    monkeypatch.setattr(AsyncContext, "aclose", recording_aclose)
    app = FakeApp(startup_error=RuntimeError("startup failed"))
    with pytest.raises(RuntimeError, match="startup failed"):
        await AsyncContext.from_app(app, api_key=None)
    (context,) = closed
    assert context.http_client.is_closed


async def test_create_conflict_adoption(aclient, monkeypatch, retries_enabled):
    """A 409 on a retried create adopts the matching node made by the lost attempt."""
    real_send = aclient.context.send
    state = {"lose_response": False, "reach_server": False}

    async def flaky_send(draft):
        if draft.method == "POST" and state["lose_response"]:
            state["lose_response"] = False
            if state["reach_server"]:
                await real_send(draft)  # the create reaches the server...
            raise httpx.ReadError("simulated lost response")  # ...the response is lost
        return await real_send(draft)

    monkeypatch.setattr(aclient.context, "send", flaky_send)
    # The lost attempt created the node; the retry's 409 Conflict refers
    # to it, and it matches the request, so it is adopted.
    state.update(lose_response=True, reach_server=True)
    adopted = await aclient.create_container("adopted", metadata={"a": 1})
    assert adopted.item["id"] == "adopted"
    assert dict(adopted.metadata) == {"a": 1}
    # A genuine collision (an existing node that does not match the
    # request) is not adopted: the 409 propagates.
    state.update(lose_response=True, reach_server=False)
    with pytest.raises(ClientError) as exc_info:
        await aclient.create_container("adopted", metadata={"other": 2})
    assert exc_info.value.response.status_code == httpx.codes.CONFLICT
