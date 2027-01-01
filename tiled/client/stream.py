import abc
import base64
import concurrent.futures
import inspect
import json
import logging
import threading
import time
import weakref
from collections.abc import Callable
from typing import Any, Generic, Self, TypeVar
from urllib.parse import quote

import anyio
import httpx2 as httpx
import msgpack
import stamina
import websockets.exceptions
from pydantic import ConfigDict
from websockets.sync.client import connect

from tiled.client.auth import TiledAuth

from ..client.base import BaseClient
from ..links import links_for_node
from ..media_type_registration import default_deserialization_registry
from ..stream_messages import (
    ArrayData,
    ArrayRef,
    ArraySchema,
    ChildCreated,
    ChildMetadataUpdated,
    ContainerSchema,
    Schema,
    TableData,
    TableSchema,
    Update,
)
from ..structures.core import STRUCTURE_TYPES, StructureFamily
from .context import Context
from .utils import (
    TILED_RETRY_ATTEMPTS,
    TILED_RETRY_TIMEOUT,
    client_for_item,
    handle_error,
    normalize_specs,
    retry_context,
)

T = TypeVar("T")
Callback = Callable[[T], None]

API_KEY_LIFETIME = TILED_RETRY_TIMEOUT + 15  # seconds
RECEIVE_TIMEOUT = 0.1  # seconds
# A WebSocket handshake cannot answer 401 to prompt a refresh, so the client
# refreshes an access token itself when it is this close to expiring.
ACCESS_TOKEN_EXPIRY_MARGIN = 60  # seconds


logger = logging.getLogger(__name__)

__all__ = ["Subscription"]


def _expires_soon(token: str, margin: float = ACCESS_TOKEN_EXPIRY_MARGIN) -> bool:
    """Read a JWT's 'exp' claim without verifying it; the server verifies.

    A token that is not a JWT with an 'exp' claim is treated as fresh: the
    server is the authority on it, and refreshing before every connection
    would hammer the refresh endpoint.
    """
    try:
        payload = token.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        return (
            json.loads(base64.urlsafe_b64decode(payload))["exp"] - time.time() < margin
        )
    except (IndexError, ValueError, KeyError, TypeError):
        return False


def _auth_header(context: Context) -> tuple[str | None, dict | None]:
    """Return (Authorization header, key_info of an API key minted for it).

    key_info is None unless a short-lived API key was minted, which the caller
    must revoke.
    """
    if not context.authenticated:
        return None, None
    if context.api_key is not None:
        return f"Apikey {context.api_key}", None
    if isinstance(context.http_client.auth, TiledAuth):
        access_token = context.http_client.auth.sync_get_token(
            "access_token", reload_from_disk=True
        )
        if access_token is None or _expires_soon(access_token):
            access_token = context.force_auth_refresh()["access_token"]
        return f"Bearer {access_token}", None
    # Request a short-lived API key to use for authenticating the WS connection.
    key_info = context.create_api_key(expires_in=API_KEY_LIFETIME, note="websocket")
    return f"Apikey {key_info['secret']}", key_info


class _TestClientWebsocketWrapper:
    """Wrapper for TestClient websockets."""

    def __init__(self, http_client, uri: httpx.URL):
        self._http_client = http_client
        self._uri = uri
        self._websocket = None
        self._connection_lock = threading.Lock()

    def connect(
        self,
        auth_header: str | None,
        start: int | None = None,
        max_size: int = 1_000_000,
    ):
        """Connect to the websocket."""
        params = self._uri.params
        headers = {}
        if auth_header:
            headers["Authorization"] = auth_header
        if start is not None:
            params = params.set("start", start)
        # Note: max_size is ignored for test client websockets
        with self._connection_lock:
            self._websocket = self._http_client.websocket_connect(
                str(self._uri.copy_with(params=params)),
                headers=headers,
            )
            self._websocket.__enter__()

    def recv(self, timeout=None):
        """Receive data from websocket with consistent interface."""
        # Hide this import because it is only used for ASGI (tests)
        # we do not want a server dependency in the client.
        import anyio
        import starlette.websockets

        try:
            return self._websocket.receive_bytes()
        except starlette.websockets.WebSocketDisconnect:
            return None
        except anyio.ClosedResourceError:
            # starlette >=1.0 raises this when receiving on a session that has been
            # closed (e.g. the test session was torn down); treat it the same as a disconnect.
            return None

    def close(self):
        """Close websocket connection."""
        with self._connection_lock:
            if self._websocket is not None:
                self._websocket.__exit__(None, None, None)


class _RegularWebsocketWrapper:
    """Wrapper for regular websockets."""

    def __init__(self, http_client, uri: httpx.URL):
        self._http_client = http_client
        self._uri = uri
        self._websocket = None

    def connect(
        self,
        auth_header: str | None,
        start: int | None = None,
        max_size: int = 1_000_000,
    ):
        """Connect to the websocket."""
        params = self._uri.params
        headers = {}
        if auth_header:
            headers["Authorization"] = auth_header
        if start is not None:
            params = params.set("start", start)
        websocket = connect(
            str(self._uri.copy_with(params=params)),
            additional_headers=headers,
            max_size=max_size,
        )
        # The connection outlives this call, so it cannot be used in a `with`
        # block; enter it by hand instead (close() releases it). Calling
        # connect() without entering it is deprecated in websockets 17.1, and
        # its replacement, connect(..., legacy=True), fails on releases
        # before 17.1, which have no `legacy` parameter.
        self._websocket = websocket.__enter__()

    def recv(self, timeout=None):
        """Receive data from websocket with consistent interface."""
        try:
            return self._websocket.recv(timeout=timeout)
        except websockets.exceptions.ConnectionClosedOK:
            return None

    def close(self):
        """Close websocket connection."""
        self._websocket.close()


class CallbackRegistry(Generic[T]):
    """
    Distribute updates to user-provided callback functions.

    Parameters
    ----------

    executor : concurrent.futures.Executor
        Launches tasks asynchronously, in response to updates
    """

    def __init__(self, executor: concurrent.futures.Executor):
        self._executor = executor
        self._callbacks: set[T] = set()

    @property
    def executor(self):
        return self._executor

    def process(self, update: T):
        "Fan an update out to all registered callbacks."
        for ref in self._callbacks:
            callback = ref()
            if callback is not None:
                self.executor.submit(callback, update)

    def add_callback(self, callback: Callback[T]) -> Self:
        """
        Register a callback to be run when the Subscription receives an update.

        The callback registry only holds a weak reference to the callback. If
        no hard references are held elsewhere in the program, the callback will
        be silently removed.

        Parameters
        ----------
        callback : Callback

        Returns
        -------
        Subscription

        Examples
        --------

        Simply subscribe the print function.

        >>> sub.add_callback(print)

        Subscribe a custom function.

        >>> def f(sub, data):
                ...

        >>> sub.add_callback(f)

        Start receiving updates, beginning with the next one.

        >>> sub.start()

        Or start receiving updates beginning as far back as the server has
        available.

        >>> sub.start(0)

        Or start receiving updates beginning with a specific sequence number.

        >>> sub.start(3)

        The method calls can be chained like:

        >>> sub.add_callback(f).add_callback(g).start()

        """

        def cleanup(ref: weakref.ref) -> None:
            # When an object is garbage collected, remove its entry
            # from the set of callbacks.
            self._callbacks.remove(ref)

        if inspect.ismethod(callback):
            # This holds the reference to the method until the object it is
            # bound to is garbage collected.
            ref = weakref.WeakMethod(callback, cleanup)
        else:
            ref = weakref.ref(callback, cleanup)
        self._callbacks.add(ref)

    def remove_callback(self, callback: Callback[T]) -> Self:
        """
        Unregister a callback.

        Parameters
        ----------
        callback : Callback

        Returns
        -------
        Subscription
        """
        self._callbacks.remove(callback)


class Subscription(abc.ABC):
    """
    Subscribe to streaming updates from a node.

    Parameters
    ----------
    context : tiled.client.Context
        Provides connection to Tiled server
    segments : list[str]
        Path to node of interest, given as a list of path segments
    executor : concurrent.futures.Executor, optional
        Launches tasks asynchronously, in response to updates. By default,
        a concurrent.futures.ThreadPoolExecutor is used. It is
        configured with a single worker thread, which guarantees that
        updates will be processed sequentially in the order they are
        received.
    """

    def __init__(
        self,
        context: Context,
        segments: list[str] | None = None,
        executor: concurrent.futures.Executor | None = None,
    ):
        segments = segments or ["/"]
        self._context = context
        self._segments = segments
        self._executor = executor or concurrent.futures.ThreadPoolExecutor(
            max_workers=1
        )
        params = {"envelope_format": "msgpack"}
        scheme = "wss" if context.api_uri.scheme == "https" else "ws"
        self._node_path = "/".join(
            f"/{quote(segment, safe='')}" for segment in segments
        )
        uri_path = "/api/v1/stream/single" + self._node_path
        self._uri = httpx.URL(
            str(context.api_uri.copy_with(scheme=scheme, path=uri_path)),
            params=params,
        )
        self._schema = None
        self._connected_event = threading.Event()
        self._disconnect_lock = threading.Lock()
        self._disconnect_event = threading.Event()
        self._thread = None
        self._error: BaseException | None = None  # What ended the thread, if anything
        self._last_received_sequence = None  # Track last sequence for reconnection
        if getattr(self.context.http_client, "app", None):
            self._websocket = _TestClientWebsocketWrapper(
                context.http_client, self._uri
            )
        else:
            self._websocket = _RegularWebsocketWrapper(context.http_client, self._uri)
        self.stream_closed: CallbackRegistry[Subscription] = CallbackRegistry(
            self.executor
        )
        self.disconnected: CallbackRegistry[Subscription] = CallbackRegistry(
            self.executor
        )

    @property
    def executor(self):
        return self._executor

    def __repr__(self):
        return f"<{type(self).__name__} {self._node_path} >"

    @property
    def context(self) -> Context:
        return self._context

    @property
    def segments(self) -> list[str]:
        return self._segments

    def _run(self, start: int | None = None, max_size: int = 1_000_000) -> None:
        """Outer loop - runs for the lifecycle of the Subscription."""
        try:
            self._run_until_disconnected(start, max_size)
        except BaseException as exc:
            self._error = exc
            raise
        finally:
            # Whether connected, failed or finished, nothing is waited for.
            self._connected_event.set()

    def _run_until_disconnected(self, start: int | None, max_size: int) -> None:
        if self._disconnect_event.is_set():
            raise RuntimeError("Cannot be restarted once stopped.")

        while not self._disconnect_event.is_set():
            # Resume from last received sequence if reconnecting. _connect
            # already retries; if its attempts are exhausted, propagate the
            # error instead of starting another round of connection attempts.
            start_from = (
                self._last_received_sequence + 1
                if self._last_received_sequence is not None
                else start
            )
            self._connect(start_from, max_size=max_size)
            try:
                self._receive()
            except (websockets.exceptions.ConnectionClosedError, OSError) as exc:
                # Check if it's a "message too big" error
                # The client sends close code 1009 when received message exceeds max_size
                close_code = None
                if isinstance(exc, websockets.exceptions.ConnectionClosedError):
                    close_code = (
                        exc.sent.code if hasattr(exc, "sent") and exc.sent else None
                    )

                if close_code == 1009:  # MESSAGE_TOO_BIG
                    logger.error(
                        f"Message exceeds max_size ({max_size} bytes). "
                        f"Subscription will disconnect permanently. "
                        f"Increase max_size in start() to receive large messages."
                    )
                    # Permanently disconnect - do not skip the message or reconnect
                    break

                # Connection lost (not MESSAGE_TOO_BIG), close the websocket and reconnect
                try:
                    self._websocket.close()
                except Exception:
                    pass  # Ignore errors closing failed connection
                continue
            # Clean shutdown (no exception)
            break

    @stamina.retry(
        on=(websockets.exceptions.ConnectionClosedError, OSError),
        attempts=TILED_RETRY_ATTEMPTS,
        wait_max=TILED_RETRY_TIMEOUT,
    )
    def _connect(self, start: int | None = None, max_size: int = 1_000_000) -> None:
        """Connect to websocket with retry."""
        if self._disconnect_event.is_set():
            raise RuntimeError("Cannot be restarted once stopped.")

        # Reset schema so first message on new connection is parsed as schema
        self._schema = None
        auth_header, key_info = _auth_header(self.context)
        try:
            self._websocket.connect(auth_header, start, max_size=max_size)
        finally:
            if key_info is not None:
                # Connected or not, this attempt is done with the API key; a
                # retry mints its own.
                # TODO: Implement single-use API keys so that revoking is not
                # necessary.
                self.context.revoke_api_key(key_info["first_eight"])
        self._connected_event.set()

    def _receive(self) -> None:
        """Receive and process websocket messages."""
        while not self._disconnect_event.is_set():
            try:
                data = self._websocket.recv(timeout=RECEIVE_TIMEOUT)
            except (TimeoutError, anyio.EndOfStream):
                continue
            # Let ConnectionClosedError and OSError propagate to _run()

            if data is None:
                self.stream_closed.process(self)
                self._disconnect()
                return

            try:
                if self._schema is None:
                    self._schema = parse_schema(data)
                    continue
                else:
                    update = parse_update(self, data, self._schema)
            except Exception:
                logger.exception(
                    "A websocket message will be ignored because it could not be parsed."
                )
                continue

            self._last_received_sequence = update.sequence
            self.process(update)

    @abc.abstractmethod
    def process(self, *args) -> None:
        pass

    def start(self, start: int | None = None, max_size: int = 1_000_000) -> None:
        """
        Connect to the websocket, and block while receiving and processing updates.

        Parameters
        ----------
        start : int, optional
            By default, the stream begins from the most recent update. Use this
            parameter to replay from some earlier update. Use 1 to start from
            the first item, 0 to start from as far back as available (which may
            be later than the first item), or any positive integer to start
            from a specific point in the sequence. The server replays a
            limited number of past updates (1000 unless it is configured
            otherwise), so a replay may begin later than requested.
        max_size : int, optional
            Maximum size in bytes for incoming WebSocket messages. Default is 1 MB.
            Increase this if you expect to receive large messages.

        Examples
        --------

        Starting the Subscription blocks the current thread. Use Ctrl+C to interrupt.

        >>> sub.start()

        Start with a larger max message size.

        >>> sub.start(max_size=10_000_000)

        """
        try:
            self._run(start, max_size=max_size)  # blocks
        finally:
            self.disconnect()

    def start_in_thread(
        self, start: int | None = None, max_size: int = 1_000_000
    ) -> Self:
        """
        Start a thread to connect to the websocket and receive updates. Blocks until the
        Websocket client is connected.

        Parameters
        ----------
        start : int, optional
            By default, the stream begins from the most recent update. Use this
            parameter to replay from some earlier update. Use 1 to start from
            the first item, 0 to start from as far back as available (which may
            be later than the first item), or any positive integer to start
            from a specific point in the sequence. The server replays a
            limited number of past updates (1000 unless it is configured
            otherwise), so a replay may begin later than requested.
        max_size : int, optional
            Maximum size in bytes for incoming WebSocket messages. Default is 1 MB.
            Increase this if you expect to receive large messages.

        Examples
        --------

        Starting the Subscription starts a thread that connects and receives updates.

        >>> sub.start_in_thread()

        Start with a larger max message size.

        >>> sub.start_in_thread(max_size=10_000_000)

        To stop the thread:

        >>> sub.disconnect()


        """
        name = f"tiled-subscription-{self._uri}"
        self._thread = threading.Thread(
            target=self._run,
            args=(start, max_size),
            daemon=True,
            name=name,
        )
        self._thread.start()
        # Wait until the connection is established, or the attempt has failed.
        self._connected_event.wait()
        if self._error is not None:
            raise self._error
        return self

    def _disconnect(self, wait=True) -> None:
        # This is called by the user-facing disconnect method below and also by
        # the receive loop if the server closes the connection because the
        # stream has ended.
        with self._disconnect_lock:
            if self._disconnect_event.is_set():
                return  # nothing to do
            self._disconnect_event.set()
        try:
            self._websocket.close()
        except Exception:
            # Websocket may not have been fully connected
            pass
        self.disconnected.process(self)
        self.executor.shutdown(wait=True)

    def disconnect(self, wait=True) -> None:
        "Close the websocket connection."
        self._disconnect(wait=True)
        # If start_in_thread() was used, join the thread.
        if wait and (self._thread is not None):
            self._thread.join()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.disconnect()


class ContainerSubscription(Subscription):
    """
    Subscribe to streaming updates from a container.

    Parameters
    ----------
    context : tiled.client.Context
        Provides connection to Tiled server
    segments : list[str]
        Path to node of interest, given as a list of path segments
    executor : concurrent.futures.Executor, optional
        Launches tasks asynchronously, in response to updates. By default,
        a concurrent.futures.ThreadPoolExecutor is used.
    structure_clients : dict
    """

    def __init__(
        self,
        context: Context,
        segments: list[str] | None = None,
        executor: concurrent.futures.Executor | None = None,
        structure_clients: dict | None = None,
    ):
        super().__init__(context, segments, executor)
        self.structure_clients = structure_clients
        self.child_created: CallbackRegistry[LiveChildCreated] = CallbackRegistry(
            self.executor
        )
        self.child_metadata_updated: CallbackRegistry[LiveChildMetadataUpdated] = (
            CallbackRegistry(self.executor)
        )

    def process(self, update: Update):
        if update.type == "container-child-created":
            self.child_created.process(update)
        elif update.type == "container-child-metadata-updated":
            self.child_metadata_updated.process(update)
        else:
            raise RuntimeError(f"Received update with unexpected type: {update}")


class ArraySubscription(Subscription):
    """
    Subscribe to streaming updates from an array.

    Parameters
    ----------
    context : tiled.client.Context
        Provides connection to Tiled server
    segments : list[str]
        Path to node of interest, given as a list of path segments
    executor : concurrent.futures.Executor, optional
        Launches tasks asynchronously, in response to updates. By default,
        a concurrent.futures.ThreadPoolExecutor is used.
    """

    def __init__(
        self,
        context: Context,
        segments: list[str] | None = None,
        executor: concurrent.futures.Executor | None = None,
    ):
        super().__init__(context, segments, executor)
        self.new_data: CallbackRegistry[LiveArrayData | LiveArrayRef] = (
            CallbackRegistry(self.executor)
        )

    def process(self, update: Update):
        self.new_data.process(update)


class TableSubscription(Subscription):
    """
    Subscribe to streaming updates from an table.

    Parameters
    ----------
    context : tiled.client.Context
        Provides connection to Tiled server
    segments : list[str]
        Path to node of interest, given as a list of path segments
    executor : concurrent.futures.Executor, optional
        Launches tasks asynchronously, in response to updates. By default,
        a concurrent.futures.ThreadPoolExecutor is used.
    """

    def __init__(
        self,
        context: Context,
        segments: list[str] | None = None,
        executor: concurrent.futures.Executor | None = None,
    ):
        super().__init__(context, segments, executor)
        self.new_data: CallbackRegistry[LiveTableData] = CallbackRegistry(self.executor)

    def process(self, update: Update):
        self.new_data.process(update)


class UnparseableMessage(RuntimeError):
    "Message can be decoded but cannot be interpreted by the application"

    pass


def parse_schema(data: bytes) -> Schema:
    "Parse msgpack-encoded bytes into a Schema model."
    message = msgpack.unpackb(data)
    try:
        message_type = message["type"]
    except KeyError:
        raise UnparseableMessage(f"Message does not designate a 'type': {message!r}")
    try:
        cls = SCHEMA_MESSAGE_TYPES[message_type]
    except KeyError:
        raise UnparseableMessage(f"Unrecognized schema message type {message_type!r}")
    return cls(**message)


def parse_update(subscription: Subscription, data: bytes, schema: Schema) -> Update:
    "Parse msgpack-encoded bytes into an Update model."
    message = msgpack.unpackb(data)
    try:
        message_type = message["type"]
    except KeyError:
        raise UnparseableMessage(f"Message does not designate a 'type': {message!r}")
    try:
        cls = UPDATE_MESSAGE_TYPES[message_type]
    except KeyError:
        raise UnparseableMessage(f"Unrecognized message type {message_type!r}")
    return cls(subscription=subscription, **message, **schema.content())


class LiveChildCreated(ChildCreated):
    model_config = ConfigDict(arbitrary_types_allowed=True)
    subscription: ContainerSubscription

    def _item(self) -> dict[str, Any]:
        "Utility method for building the dict representation of the node"
        # This has some code in common with tiled.client.container.Container.new.
        # It is unavoidably a bit fiddly. It can be improved when we are more
        # consistent about what is a parsed object and what is a dict.
        item = {
            "id": self.key,
            "attributes": {
                "ancestors": self.subscription.segments,
                "metadata": self.metadata,
                "structure_family": self.structure_family,
                "specs": normalize_specs(self.specs or []),
                "data_sources": self.data_sources,
                "access_tags": self.access_tags,
            },
        }
        if self.structure_family == StructureFamily.container:
            structure_for_item = {"contents": None, "count": None}
            structure_for_links = None
        else:
            (data_source,) = self.data_sources
            structure_for_item = data_source.structure
            structure_type = STRUCTURE_TYPES[item["attributes"]["structure_family"]]
            structure_for_links = structure_type.from_json(structure_for_item)
        item["attributes"]["structure"] = structure_for_item
        base_url = self.subscription.context.server_info.links["self"]
        path_str = "/".join(self.subscription.segments + [self.key])
        item["links"] = links_for_node(
            self.structure_family, structure_for_links, base_url, path_str
        )
        return item

    def child(self) -> BaseClient:
        "Construct a client object for the newly-created child."
        return client_for_item(
            self.subscription.context,
            self.subscription.structure_clients,
            self._item(),
        )

    @property
    def uri(self) -> str:
        "The URI to the newly-created child"
        item = self._item()
        return item["links"]["self"]


class LiveChildMetadataUpdated(ChildMetadataUpdated):
    model_config = ConfigDict(arbitrary_types_allowed=True)
    subscription: ContainerSubscription


class LiveArrayData(ArrayData):
    model_config = ConfigDict(arbitrary_types_allowed=True)
    subscription: ArraySubscription

    def data(self):
        "Decode array"
        # Registration occurs on import. Ensure this is imported.
        from ..serialization import array

        del array

        # Decode payload (bytes) into array.
        deserializer = default_deserialization_registry.dispatch("array", self.mimetype)
        return deserializer(self.payload, self.data_type.to_numpy_dtype(), self.shape)


class LiveArrayRef(ArrayRef):
    model_config = ConfigDict(arbitrary_types_allowed=True)
    subscription: ArraySubscription

    def data(self):
        "Fetch array"
        import numpy

        for attempt in retry_context():
            with attempt:
                content = handle_error(
                    self.subscription.context.http_client.get(
                        self.uri,
                        headers={"Accept": "application/octet-stream"},
                    )
                ).read()
        # Decode payload (bytes) into array.
        numpy_dtype = self.data_type.to_numpy_dtype()
        if self.patch:
            shape = self.patch.shape
        else:
            shape = self.shape
        return numpy.frombuffer(content, dtype=numpy_dtype).reshape(shape)


class LiveTableData(TableData):
    model_config = ConfigDict(arbitrary_types_allowed=True)
    subscription: TableSubscription

    def data(self):
        "Get table"
        # Registration occurs on import. Ensure this is imported.
        from ..serialization import table

        del table

        # Decode payload (bytes) into table.
        deserializer = default_deserialization_registry.dispatch("table", self.mimetype)
        return deserializer(self.payload)


SCHEMA_MESSAGE_TYPES = {
    "array-schema": ArraySchema,
    "container-schema": ContainerSchema,
    "table-schema": TableSchema,
}
UPDATE_MESSAGE_TYPES = {
    "container-child-created": LiveChildCreated,
    "container-child-metadata-updated": LiveChildMetadataUpdated,
    "array-data": LiveArrayData,
    "array-ref": LiveArrayRef,
    "table-data": LiveTableData,
}
