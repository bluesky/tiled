"""Unit tests for the auth path used by client streaming.

These exercise the branching logic directly (no real websocket/server),
mirroring the style of test_transport.py.

Streaming authenticates via the Authorization header on the WebSocket
handshake: 'Apikey SECRET' or 'Bearer TOKEN'. The server side of this lives in
tiled.server.authentication.websocket_credentials.
"""

import threading
from unittest.mock import MagicMock, patch

import httpx
import msgpack
import pytest
import stamina
import websockets.exceptions
from websockets.frames import Close

from tiled.client.auth import TiledAuth
from tiled.client.stream import (
    API_KEY_LIFETIME,
    ContainerSubscription,
    Subscription,
    _RegularWebsocketWrapper,
)


def test_regular_websocket_wrapper_sends_auth_header():
    uri = httpx.URL("ws://example.com/api/v1/stream/single/node")
    wrapper = _RegularWebsocketWrapper(MagicMock(), uri)

    with patch("tiled.client.stream.connect") as mock_connect:
        wrapper.connect("Bearer tok123")

    _, kwargs = mock_connect.call_args
    assert kwargs["additional_headers"] == {"Authorization": "Bearer tok123"}


def test_regular_websocket_wrapper_sends_no_header_when_anonymous():
    uri = httpx.URL("ws://example.com/api/v1/stream/single/node")
    wrapper = _RegularWebsocketWrapper(MagicMock(), uri)

    with patch("tiled.client.stream.connect") as mock_connect:
        wrapper.connect(None)

    _, kwargs = mock_connect.call_args
    assert kwargs["additional_headers"] == {}


def test_regular_websocket_wrapper_passes_start_as_query_param():
    uri = httpx.URL("ws://example.com/api/v1/stream/single/node")
    wrapper = _RegularWebsocketWrapper(MagicMock(), uri)

    with patch("tiled.client.stream.connect") as mock_connect:
        wrapper.connect(None, start=7)

    args, _ = mock_connect.call_args
    assert "start=7" in args[0]


def make_subscription_double(access_token=None, api_key=None, is_tiled_auth=True):
    """A bare double for Subscription with only the attributes _connect touches."""
    sub = MagicMock()
    sub._disconnect_event.is_set.return_value = False
    if is_tiled_auth:
        sub.context.http_client.auth = MagicMock(spec=TiledAuth)
        sub.context.http_client.auth.sync_get_token.return_value = access_token
    else:
        sub.context.http_client.auth = MagicMock()  # not a TiledAuth instance
    sub.context.api_key = api_key
    sub.context.authenticated = (api_key is not None) or (access_token is not None)
    sub.context.create_api_key.return_value = {
        "secret": "short-lived-secret",
        "first_eight": "12345678",
    }
    return sub


def test_connect_sends_no_header_when_unauthenticated():
    sub = make_subscription_double()
    sub.context.authenticated = False

    Subscription._connect(sub)

    sub._websocket.connect.assert_called_once_with(None, None, max_size=1_000_000)
    sub.context.create_api_key.assert_not_called()


def test_connect_uses_api_key_when_present():
    sub = make_subscription_double(api_key="single-user-key")

    Subscription._connect(sub)

    sub._websocket.connect.assert_called_once_with(
        "Apikey single-user-key", None, max_size=1_000_000
    )
    sub.context.create_api_key.assert_not_called()


def test_connect_uses_bearer_token_for_tiled_auth():
    sub = make_subscription_double(access_token="tok123")

    Subscription._connect(sub)

    sub.context.http_client.auth.sync_get_token.assert_called_once_with(
        "access_token", reload_from_disk=True
    )
    sub._websocket.connect.assert_called_once_with(
        "Bearer tok123", None, max_size=1_000_000
    )
    sub.context.create_api_key.assert_not_called()


def test_connect_requests_and_revokes_short_lived_key_for_other_auth():
    # Authenticated, but not via an API key and not via TiledAuth: fall back to
    # minting a short-lived API key for the handshake, then revoking it.
    sub = make_subscription_double(is_tiled_auth=False)
    sub.context.authenticated = True

    Subscription._connect(sub)

    sub.context.create_api_key.assert_called_once_with(
        expires_in=API_KEY_LIFETIME, note="websocket"
    )
    sub._websocket.connect.assert_called_once_with(
        "Apikey short-lived-secret", None, max_size=1_000_000
    )
    sub.context.revoke_api_key.assert_called_once_with("12345678")


def test_connect_revokes_short_lived_key_when_connect_fails():
    # Each retried attempt mints a key; a failed attempt must not leave it live.
    sub = make_subscription_double(is_tiled_auth=False)
    sub.context.authenticated = True
    sub._websocket.connect.side_effect = OSError("connection refused")

    with pytest.raises(OSError):
        Subscription._connect.__wrapped__(sub)

    sub.context.revoke_api_key.assert_called_once_with("12345678")


@pytest.fixture
def retrying_subscription():
    context = MagicMock()
    context.api_uri = httpx.URL("http://example.com/api/v1/")
    context.http_client.app = None
    context.authenticated = False
    subscription = ContainerSubscription(context, segments=["node"])
    stamina.set_active(True)
    try:
        with stamina.set_testing(True, attempts=2):
            yield subscription
    finally:
        subscription.disconnect()
        stamina.set_active(False)


@pytest.mark.parametrize("how", ["start", "start_in_thread"])
def test_subscription_initial_connection_retry_exhaustion(
    retrying_subscription, monkeypatch, how
):
    error = OSError("connection refused")
    thread_errors = []
    # _run records the error for start_in_thread and also re-raises it on
    # the background thread. Capture the latter to compare both errors.
    monkeypatch.setattr(
        threading, "excepthook", lambda args: thread_errors.append(args.exc_value)
    )
    # An extra attempt is a regression. Fail immediately instead of looping.
    with patch(
        "tiled.client.stream.connect",
        side_effect=[error, error, AssertionError("restarted exhausted retries")],
    ) as mock_connect:
        with pytest.raises(OSError) as exc_info:
            getattr(retrying_subscription, how)(start=3)
        retrying_subscription.disconnect()
    assert exc_info.value is error
    assert thread_errors == ([error] if how == "start_in_thread" else [])
    assert mock_connect.call_count == 2


@pytest.mark.parametrize("recovers", [False, True])
@pytest.mark.parametrize(
    "receive_error",
    [
        OSError("connection lost"),
        websockets.exceptions.ConnectionClosedError(None, None),
    ],
)
def test_subscription_reconnection_retries_from_last_sequence(
    retrying_subscription, recovers, receive_error
):
    socket = MagicMock()
    schema = msgpack.packb({"type": "container-schema", "version": 1})
    update = msgpack.packb(
        {
            "type": "container-child-metadata-updated",
            "sequence": 3,
            "timestamp": "2026-01-01T00:00:00Z",
            "key": "child",
            "metadata": {"value": 1},
            "specs": [],
        }
    )
    socket.recv.side_effect = [schema, update, receive_error]
    connection = MagicMock()
    connection.__enter__.return_value = socket
    error = OSError("connection refused")
    if recovers:
        recovered_socket = MagicMock()
        close = Close(1000, "Producer ended stream")
        recovered_socket.recv.side_effect = [
            schema,
            websockets.exceptions.ConnectionClosedOK(close, close, True),
        ]
        recovered_connection = MagicMock()
        recovered_connection.__enter__.return_value = recovered_socket
        attempts = [connection, error, recovered_connection]
    else:
        attempts = [connection, error, error]
    # Guard against the exhausted handshake retry loop starting again.
    attempts.append(AssertionError("restarted exhausted retries"))
    with patch("tiled.client.stream.connect", side_effect=attempts) as mock_connect:
        if recovers:
            retrying_subscription.start(start=3)
        else:
            with pytest.raises(OSError) as exc_info:
                retrying_subscription.start(start=3)
            assert exc_info.value is error
    assert mock_connect.call_count == 3
    starts = [
        httpx.URL(call.args[0]).params["start"] for call in mock_connect.call_args_list
    ]
    assert starts == ["3", "4", "4"]
    socket.close.assert_called()
