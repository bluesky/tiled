import asyncio
import gc

import meteorjson as orjson
import msgpack
import numpy as np
import pytest
from starlette.websockets import WebSocketDisconnect

from tiled.catalog import in_memory
from tiled.client import Context, from_context
from tiled.server import streaming
from tiled.server.app import build_app
from tiled.structures.bytes import BytesStructure
from tiled.structures.core import StructureFamily
from tiled.structures.data_source import Asset, DataSource, Management
from tiled.utils import ensure_uri


def test_register_datastore_lowercases_name():
    # Ensure registering a datastore records it under the lowercase key.
    try:

        @streaming.register_datastore("MiXeDCaSe")
        class DummyStreamingDatastore: ...

        assert streaming._DATASTORES["mixedcase"] is DummyStreamingDatastore
    finally:
        streaming._DATASTORES.pop("mixedcase", None)


def test_streaming_cache_requires_backend():
    # Validate guard rails around missing configuration.
    try:
        streaming.StreamingCache({})
    except ValueError as exc:
        assert "backend not specified" in str(exc)
    else:
        raise AssertionError("StreamingCache should require a backend name.")


def test_streaming_cache_unknown_backend():
    # Unknown backends should surface a helpful error.
    try:
        streaming.StreamingCache({"datastore": "does-not-exist"})
    except ValueError as exc:
        assert "Unknown backend" in str(exc)
    else:
        raise AssertionError("StreamingCache should reject unknown backends.")


def test_streaming_cache_config_source_validation():
    from pydantic import ValidationError

    from tiled.config import StreamingCacheConfig

    # Exactly one source is required: neither is an error...
    with pytest.raises(ValidationError, match="either 'uri' or 'sentinels'"):
        StreamingCacheConfig()
    # ...and setting both is ambiguous.
    with pytest.raises(ValidationError, match="only one of 'uri' or 'sentinels'"):
        StreamingCacheConfig(
            uri="redis://h:6379", sentinels=["h1:26379"], service_name="c"
        )
    # The Sentinel path requires a service_name...
    with pytest.raises(ValidationError, match="'service_name' is required"):
        StreamingCacheConfig(sentinels=["h1:26379"])
    # ...and each sentinel must be host:port.
    with pytest.raises(ValidationError, match="must be 'host:port'"):
        StreamingCacheConfig(sentinels=["h1"], service_name="c")
    # Sentinel-only fields with a 'uri' are rejected (ssl would otherwise leave
    # a connection the operator thinks is encrypted running in plaintext).
    with pytest.raises(ValidationError, match="'ssl' applies to the 'sentinels'"):
        StreamingCacheConfig(uri="redis://h:6379", ssl=True)
    with pytest.raises(ValidationError, match="'service_name' is only used"):
        StreamingCacheConfig(uri="redis://h:6379", service_name="c")
    with pytest.raises(ValidationError, match="'password' is only used"):
        StreamingCacheConfig(uri="redis://h:6379", password="secret")

    # Valid standalone (uri) and Sentinel configs.
    assert StreamingCacheConfig(uri="redis://h:6379").sentinels is None
    ha = StreamingCacheConfig(sentinels=["h1:26379", "h2:26379"], service_name="c")
    assert ha.uri is None
    assert ha.service_name == "c"


def test_websocket_replay_and_live_events(tiled_websocket_context):
    context = tiled_websocket_context
    client = from_context(context)

    node_key = "stream_replay_live"
    base = np.arange(6, dtype=np.int64)
    streaming_node = client.write_array(base, key=node_key)
    streaming_node.write(base + 1)
    streaming_node.write(base + 2)

    with context.http_client.websocket_connect(
        f"/api/v1/stream/single/{node_key}?envelope_format=msgpack&start=1",
        headers={"Authorization": "Apikey secret"},
    ) as websocket:
        schema_message, *replay_messages = [
            msgpack.unpackb(websocket.receive_bytes()) for _ in range(3)
        ]
        assert all(msg["shape"] == [6] for msg in replay_messages)

        live_msg = msgpack.unpackb(websocket.receive_bytes())
        assert live_msg["shape"] == [6]

        payload_array = np.frombuffer(live_msg["payload"], dtype=np.int64)
        expected = base + 2
        np.testing.assert_array_equal(payload_array, expected)

    context.http_client.delete(
        f"/api/v1/stream/close/{node_key}",
        headers={"Authorization": "Apikey secret"},
    )


@pytest.mark.asyncio
async def test_in_memory_cache_datastore_sequence_and_set_get():
    datastore = streaming.TTLCacheDatastore(
        {"maxsize": 10, "seq_ttl": 60, "data_ttl": 60}
    )
    node_id = "node-1"
    seq1 = await datastore.incr_seq(node_id)
    seq2 = await datastore.incr_seq(node_id)
    assert (seq1, seq2) == (1, 2)
    assert datastore._seq_cache[node_id] == 2

    metadata = {"type": "array", "shape": [2], "timestamp": "now"}
    payload = b"payload-bytes"
    await datastore.set(node_id, seq2, metadata, payload=payload)
    payload_bytes, metadata_bytes = await datastore.get(
        f"data:{node_id}:{seq2}", "payload", "metadata"
    )
    assert payload_bytes == payload
    assert orjson.loads(metadata_bytes) == metadata


@pytest.mark.asyncio
async def test_in_memory_cache_datastore_close_sets_end_of_stream():
    datastore = streaming.TTLCacheDatastore(
        {"maxsize": 10, "seq_ttl": 60, "data_ttl": 60}
    )
    node_id = "node-2"
    await datastore.close(node_id)
    payload_bytes, metadata_bytes = await datastore.get(
        "data:node-2:1", "payload", "metadata"
    )
    assert payload_bytes is None
    assert orjson.loads(metadata_bytes)["end_of_stream"] is True


@pytest.mark.asyncio
async def test_streaming_cache_close_many():
    # Nodes without an active stream or a subscriber are skipped.
    cache = streaming.StreamingCache(
        {"datastore": "memory", "maxsize": 10, "seq_ttl": 60, "data_ttl": 60}
    )
    await cache.incr_seq("node-4")
    assert await cache.close_many(["node-3", "node-4"]) == ["node-4"]
    (metadata_bytes,) = await cache._datastore.get("data:node-4:2", "metadata")
    assert orjson.loads(metadata_bytes)["end_of_stream"] is True
    assert await cache._datastore.get("data:node-3:1", "metadata") == [None]
    assert await cache.close_many(["node-3"]) == []
    subscriber = cache._datastore._pubsub.subscribe("notify:node-3")
    assert await cache.close_many(["node-3"]) == ["node-3"]
    assert await anext(subscriber) == 1


@pytest.mark.asyncio
async def test_redis_datastore_close_many(redis_uri, redis_key_prefix):
    # Same result as closing each active stream individually.
    datastore = streaming.RedisStreamingDatastore(
        {
            "uri": redis_uri,
            "key_prefix": redis_key_prefix,
            "data_ttl": 60,
            "seq_ttl": 600,
            "socket_timeout": 10,
            "socket_connect_timeout": 10,
        }
    )
    try:
        pubsub = datastore.client.pubsub()
        # node-5 has no stream and no subscriber; node-8 has only a subscriber.
        channels = [f"{redis_key_prefix}notify:node-{i}" for i in (6, 7, 8)]
        await pubsub.subscribe(*channels)
        for _ in channels:  # Wait until the subscriptions are confirmed.
            assert (await pubsub.get_message(timeout=5))["type"] == "subscribe"
        await datastore.incr_seq("node-6")
        await datastore.incr_seq("node-7")
        assert await datastore.close_many([]) == []
        assert await datastore.close_many(["node-5"]) == []
        closed = await datastore.close_many(["node-5", "node-6", "node-7", "node-8"])
        assert closed == ["node-6", "node-7", "node-8"]
        for key in ("data:node-6:2", "data:node-7:2", "data:node-8:1"):
            (metadata_bytes,) = await datastore.get(key, "metadata")
            assert orjson.loads(metadata_bytes)["end_of_stream"] is True
        for node_id in ("node-6", "node-7"):
            # The sequence counter expires soon after the last piece of data.
            ttl = await datastore.client.ttl(f"{redis_key_prefix}sequence:{node_id}")
            assert 0 < ttl <= 61
        # No keys were created for the node that had no stream.
        assert not await datastore.client.keys(f"{redis_key_prefix}*node-5*")
        notified = []
        while len(notified) < 3:
            message = await pubsub.get_message(
                ignore_subscribe_messages=True, timeout=5
            )
            assert message is not None, "Timeout waiting for messages"
            notified.append((message["channel"].decode(), int(message["data"])))
        assert notified == [
            (f"{redis_key_prefix}notify:node-6", 2),
            (f"{redis_key_prefix}notify:node-7", 2),
            (f"{redis_key_prefix}notify:node-8", 1),
        ]
        await pubsub.aclose()
    finally:
        await datastore.client.aclose()


@pytest.mark.asyncio
async def test_pubsub_fanout_and_cleanup():
    pubsub = streaming.PubSub()
    gen1 = pubsub.subscribe("topic")
    gen2 = pubsub.subscribe("topic")

    task1 = asyncio.create_task(gen1.__anext__())
    task2 = asyncio.create_task(gen2.__anext__())
    await pubsub.publish("topic", "hello")

    assert await asyncio.wait_for(task1, timeout=1) == "hello"
    assert await asyncio.wait_for(task2, timeout=1) == "hello"

    del task1, task2
    await gen1.aclose()
    await gen2.aclose()
    del gen1, gen2
    for _ in range(5):
        gc.collect()
        if "topic" not in pubsub._topics:
            break
        await asyncio.sleep(0)
    assert "topic" not in pubsub._topics


def test_put_data_source_on_non_array_with_streaming_cache(tmpdir):
    """PUT /data_source on a non-array node (e.g. `bytes`) must not
    crash when the server has a `streaming_cache` configured.

    """
    payload = b"opaque-bytes-payload"
    blob = tmpdir / "blob.bin"
    blob.write_binary(payload)

    catalog = in_memory(
        writable_storage=str(tmpdir),
        cache_config={
            "uri": "memory://",
            "data_ttl": 60,
            "seq_ttl": 60,
        },
    )
    with Context.from_app(build_app(catalog)) as ctx:
        client = from_context(ctx)
        data_source = DataSource(
            mimetype="application/octet-stream",
            assets=[
                Asset(
                    data_uri=ensure_uri(blob),
                    is_directory=False,
                    size=len(payload),
                    parameter="data_uris",
                    num=0,
                )
            ],
            structure_family=StructureFamily.bytes,
            structure=BytesStructure(),
            management=Management.external,
        )
        node = client.new(
            structure_family=StructureFamily.bytes,
            data_sources=[data_source],
            key="blob",
        )

        # Fetch the freshly-created data_source (with server-assigned id)
        # and echo it back through PUT /data_source. This is the exact
        # shape of call `bluesky-tiled-plugins`' validator router makes.
        response = ctx.http_client.get(
            f"/api/v1/metadata/{node.item['id']}?include_data_sources=true"
        )
        response.raise_for_status()
        [ds] = response.json()["data"]["attributes"]["data_sources"]
        put_response = ctx.http_client.put(
            f"/api/v1/data_source/{node.item['id']}",
            json={"data_source": ds},
        )
        assert put_response.status_code == 200, put_response.text


class FakeWebSocket:
    "A websocket that stays connected until `disconnect` is set."

    def __init__(self):
        self.disconnect = asyncio.Event()

    async def accept(self):
        pass

    async def receive(self):
        await self.disconnect.wait()
        return {"type": "websocket.disconnect", "code": 1000}

    async def close(self, code=1000, reason=None):
        pass


async def replay(datastore, node_id, start, *, stop_after=None):
    """Subscribe to a node from `start`, then disconnect.

    The client disconnects once `stop_after` messages have been sent, or
    otherwise when the replay is over. Return the sequences sent to the
    client, the number of lookups made in the datastore, and the number of
    times another task got to run before the client disconnected.
    """
    websocket = FakeWebSocket()
    sent = []
    lookups = 0
    ticks = 0
    ticks_at_disconnect = None
    original_get = datastore.get

    async def counting_get(key, *fields):
        nonlocal lookups
        lookups += 1
        return await original_get(key, *fields)

    datastore.get = counting_get

    async def formatter(websocket_, metadata, payload):
        nonlocal ticks_at_disconnect
        if "sequence" in metadata:
            sent.append(metadata["sequence"])
        if stop_after is not None and len(sent) == stop_after:
            ticks_at_disconnect = ticks
            websocket.disconnect.set()

    async def tick():
        nonlocal ticks
        while True:
            ticks += 1
            await asyncio.sleep(0)

    handler = datastore.make_ws_handler(
        websocket, formatter, "http://test/array/full/x", node_id, {"type": "schema"}
    )
    ticker = asyncio.create_task(tick())
    task = asyncio.create_task(handler(start))
    try:
        if stop_after is None:
            # The replay is over when the lookups stop.
            previous = None
            while lookups != previous:
                previous = lookups
                await asyncio.sleep(0.05)
            websocket.disconnect.set()
        await asyncio.wait_for(task, timeout=60)
    finally:
        ticker.cancel()
        datastore.get = original_get
    return sent, lookups, ticks_at_disconnect


async def filled_datastore(node_id, count, **settings):
    datastore = streaming.TTLCacheDatastore(
        {"maxsize": 100_000, "seq_ttl": 60, "data_ttl": 60, **settings}
    )
    for _ in range(count):
        sequence = await datastore.incr_seq(node_id)
        await datastore.set(node_id, sequence, {"sequence": sequence, "shape": [1]})
    return datastore


@pytest.mark.asyncio
async def test_replay_sends_requested_history():
    datastore = await filled_datastore("node", 20)
    sent, _, _ = await replay(datastore, "node", 15)
    assert sent == [15, 16, 17, 18, 19, 20]


@pytest.mark.asyncio
async def test_replay_is_limited_to_max_replay():
    "A subscriber far behind gets the most recent `max_replay` messages."
    datastore = await filled_datastore("node", 20, max_replay=5)
    sent, lookups, _ = await replay(datastore, "node", 0)
    assert sent == [16, 17, 18, 19, 20]
    assert lookups == 5


@pytest.mark.asyncio
async def test_replay_work_is_bounded_when_history_has_expired():
    """The work done for one subscriber does not grow with the sequence counter.

    The counter outlives the data, so most of the sequences may be gone.
    """
    datastore = await filled_datastore("node", 3)
    datastore._seq_cache["node"] = 5_000_000
    sent, lookups, _ = await replay(datastore, "node", 1)
    assert sent == []
    assert lookups == 1000  # the default max_replay


@pytest.mark.asyncio
async def test_replay_lets_other_requests_run():
    "The replay gives up the event loop between messages."
    datastore = await filled_datastore("node", 200)
    sent, _, ticks = await replay(datastore, "node", 1, stop_after=200)
    assert len(sent) == 200
    assert ticks >= 199


@pytest.mark.asyncio
async def test_replay_stops_when_client_disconnects():
    datastore = await filled_datastore("node", 500)
    sent, lookups, _ = await replay(datastore, "node", 1, stop_after=3)
    assert lookups < 20


def test_max_replay_setting():
    from tiled.config import StreamingCacheConfig

    assert StreamingCacheConfig(uri="memory").max_replay == 1000
    assert StreamingCacheConfig(uri="memory", max_replay=50).max_replay == 50
    with pytest.raises(ValueError):
        StreamingCacheConfig(uri="memory", max_replay=0)


@pytest.mark.asyncio
@pytest.mark.parametrize("start", [0, -1])
async def test_replay_from_as_far_back_as_available(start):
    "0 and -1 both ask for everything available."
    datastore = await filled_datastore("node", 20)
    sent, _, _ = await replay(datastore, "node", start)
    assert sent == list(range(1, 21))


@pytest.mark.parametrize("start", [0, -1])
def test_websocket_accepts_start_from_as_far_back_as_available(tmpdir, start):
    catalog = in_memory(
        writable_storage=str(tmpdir),
        cache_config={"uri": "memory://", "data_ttl": 60, "seq_ttl": 60},
    )
    with Context.from_app(build_app(catalog)) as context:
        client = from_context(context)
        node = client.write_array(np.arange(3), key="x")
        node.write(np.arange(3) + 1)
        with context.http_client.websocket_connect(
            f"/api/v1/stream/single/x?envelope_format=msgpack&start={start}",
            headers=dict(context.http_client.headers),
        ) as websocket:
            schema, first, second = [
                msgpack.unpackb(websocket.receive_bytes()) for _ in range(3)
            ]
        assert "payload" not in schema
        np.testing.assert_array_equal(
            np.frombuffer(first["payload"], dtype=np.int64), np.arange(3)
        )
        np.testing.assert_array_equal(
            np.frombuffer(second["payload"], dtype=np.int64), np.arange(3) + 1
        )


@pytest.mark.parametrize("start", [-2, -5_000_000])
def test_websocket_refuses_start_below_minus_one(tmpdir, start):
    catalog = in_memory(
        writable_storage=str(tmpdir),
        cache_config={"uri": "memory://", "data_ttl": 60, "seq_ttl": 60},
    )
    with Context.from_app(build_app(catalog)) as context:
        client = from_context(context)
        client.write_array(np.arange(3), key="x")
        with pytest.raises(WebSocketDisconnect) as exc_info:
            with context.http_client.websocket_connect(
                f"/api/v1/stream/single/x?start={start}",
                headers=dict(context.http_client.headers),
            ) as websocket:
                websocket.receive_json()
        assert exc_info.value.code == 1008
