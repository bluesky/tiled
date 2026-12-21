import builtins
import enum
import importlib.util
import logging
import os
import sys
import uuid
from collections import defaultdict
from collections.abc import Hashable, Iterable
from contextlib import contextmanager
from dataclasses import asdict
from pathlib import Path
from threading import Lock
from typing import Any
from urllib.parse import parse_qs, quote
from weakref import WeakValueDictionary

import httpx2 as httpx
import json_merge_patch
import jsonpatch
import msgpack
import stamina
import stamina.instrumentation

from ..structures.core import Spec
from ..type_aliases import Chunks
from ..utils import Conflicts, patch_mimetypes, path_from_uri
from ._protocol.request import RequestDraft, RetryPolicy

# Disable stamina's default retry logging hook.  Tiled handles its own retry
# messages via the _LoggingAttempt wrapper (routed to tiled.client at DEBUG).
# Other libraries that register their own stamina hooks are not affected —
# only the built-in default hook (which emits "stamina.retry_scheduled" at
# WARNING) is removed.
stamina.instrumentation.set_on_retry_hooks([])

MSGPACK_MIME_TYPE = "application/x-msgpack"


def raise_for_status(response) -> None:
    """
    Raise the `httpx.HTTPStatusError` if one occurred. Include correlation ID
    and, if the server traced the request, trace ID.
    """
    # This is adapted from the method httpx.Response.raise_for_status, modified to
    # remove the generic link to HTTP status documentation and include the
    # correlation ID and trace ID.
    request = response._request
    if request is None:
        raise RuntimeError(
            "Cannot call `raise_for_status` as the request "
            "instance has not been set on this response."
        )

    if response.is_success:
        return response

    # correlation ID may be missing if request didn't make it to the server
    correlation_id = response.headers.get("x-tiled-request-id", None)
    lookup = f"correlation ID {correlation_id}"
    # trace ID is only present if the server has tracing enabled
    if trace_id := response.headers.get("x-tiled-trace-id", None):
        lookup += f" and traces for trace ID {trace_id}"

    if response.has_redirect_location:
        message = (
            "{error_type} '{0.status_code} {0.reason_phrase}' for url '{0.url}'\n"
            "Redirect location: '{0.headers[location]}'\n"
            "For more information, server admin can search server logs for "
            "{lookup}."
        )
    else:
        message = (
            "{error_type} '{0.status_code} {0.reason_phrase}' for url '{0.url}'\n"
            "For more information, server admin can search server logs for "
            "{lookup}."
        )

    status_class = response.status_code // 100
    error_types = {
        1: "Informational response",
        3: "Redirect response",
        4: "Client error",
        5: "Server error",
    }
    error_type = error_types.get(status_class, "Invalid status code")
    message = message.format(response, error_type=error_type, lookup=lookup)
    raise httpx.HTTPStatusError(message, request=request, response=response)


# Send the tracing context of the application with each request, if the OpenTelemetry
# API is installed. `opentelemetry` is a namespace package shared by all
# `opentelemetry-*` distributions, so check for the `propagate` module itself.
if importlib.util.find_spec("opentelemetry") and importlib.util.find_spec(
    "opentelemetry.propagate"
):
    from opentelemetry import propagate as _otel_propagate
else:
    _otel_propagate = None


def inject_trace_context(request: httpx.Request) -> None:
    """Request hook: send the trace context of the application with the request.

    While the application records a trace (it has configured OpenTelemetry tracing
    and a span is in progress), the request carries the `traceparent` header, so a
    Tiled server with tracing enabled adds its spans to that trace instead of
    starting one of its own for the request. Otherwise nothing is sent.
    """
    if _otel_propagate is not None:
        _otel_propagate.inject(request.headers)


def handle_error(response: httpx.Response) -> httpx.Response:
    if not response.is_error:
        return response
    try:
        raise_for_status(response)
    except httpx.RequestError:
        raise  # Nothing to add in this case; just raise it.
    except httpx.HTTPStatusError as exc:
        if response.status_code == httpx.codes.GONE:
            detail = response.reason_phrase
            raise KeyError(f"Unable to open object: likely a broken link. {detail}")
        elif response.status_code == httpx.codes.TOO_MANY_REQUESTS:
            # Let 429 propagate as-is so stamina can respect Retry-After.
            raise
        elif response.status_code < httpx.codes.INTERNAL_SERVER_ERROR:
            # Include more detail that httpx does by default.
            if response.headers.get("Content-Type") == "application/json":
                detail = response.json().get("detail", "")
            else:
                # This can happen when we get an error from a proxy,
                # such as a 502, which serves an HTML error page.
                # Use the stock "reason phrase" for the error code
                # instead of dumping HTML into the terminal.
                detail = response.reason_phrase
            message = f"{exc.response.status_code}: {detail} {exc.request.url}"
            raise ClientError(message, exc.request, exc.response) from exc
        else:
            raise


class ClientError(httpx.HTTPStatusError):
    def __init__(self, message, request, response):
        super().__init__(message=message, request=request, response=response)


# Transport errors that can occur only *after* the request has been handed to
# the network layer: the server may have received and fully processed the
# request even though the client never received the response.
SENT_REQUEST_TRANSPORT_ERRORS = (
    httpx.ReadTimeout,
    httpx.ReadError,
    httpx.WriteTimeout,
    httpx.WriteError,
    httpx.RemoteProtocolError,
)

# Transport errors that guarantee the request never left the client: the
# connection was never established, or the request never left the local pool.
CONNECT_PHASE_TRANSPORT_ERRORS = (
    httpx.ConnectError,
    httpx.ConnectTimeout,
    httpx.PoolTimeout,
)


class FailureKind(enum.Enum):
    """Classification of a failed request, by what the server may have done.

    This is the single taxonomy behind the retry policies and idempotency
    logic below. For non-idempotent requests the central question is "may
    the mutation have happened on the server?".
    """

    # The request never left the client (connect-phase transport error).
    # The server did not process it.
    NEVER_SENT = "never_sent"

    # The request was handed to the network layer but the response was lost
    # (read/write-phase transport error). The server may have received and
    # fully processed it.
    RESPONSE_LOST = "response_lost"

    # 429 rate-limit rejection: the server explicitly refused the request
    # without processing it. Retry, honoring Retry-After.
    REFUSED = "refused"

    # 5xx response: the server or an intermediary (e.g. a proxy's 502/504)
    # failed; the request may have been fully processed regardless.
    SERVER_ERROR = "server_error"

    # Any other HTTP error response: the server processed the request and
    # rejected it. Retrying the same request cannot succeed.
    REJECTED = "rejected"

    # The request itself can never succeed: unsupported protocol (e.g. a
    # "htps://" typo) or a local protocol violation (e.g. a carriage return
    # in a header value). Retrying is pointless.
    MALFORMED = "malformed"

    # Anything else, including failures unrelated to HTTP.
    OTHER = "other"


def classify_failure(exception: Exception) -> FailureKind:
    "Classify a failed request as one of `FailureKind`."
    if isinstance(exception, httpx.HTTPStatusError):
        status_code = exception.response.status_code
        if status_code == 429:
            return FailureKind.REFUSED
        if status_code >= 500:
            return FailureKind.SERVER_ERROR
        return FailureKind.REJECTED
    if isinstance(exception, CONNECT_PHASE_TRANSPORT_ERRORS):
        return FailureKind.NEVER_SENT
    if isinstance(exception, SENT_REQUEST_TRANSPORT_ERRORS):
        return FailureKind.RESPONSE_LOST
    if isinstance(exception, (httpx.UnsupportedProtocol, httpx.LocalProtocolError)):
        return FailureKind.MALFORMED
    return FailureKind.OTHER


def http_status_code(exception: Exception) -> "int | None":
    "The status code of the response that an exception reports, if it reports one."
    if isinstance(exception, httpx.HTTPStatusError):
        return exception.response.status_code
    return None


def _retry_after_wait(response: httpx.Response) -> "bool | float":
    """Retry decision for a 429, honoring the Retry-After header.

    Returns the delay as a float so stamina uses it as the wait time, or
    True (retry with default backoff) when the header is absent or is not
    a number (e.g. an HTTP date).
    """
    retry_after = response.headers.get("Retry-After")
    if retry_after is not None:
        try:
            return float(retry_after)
        except (ValueError, TypeError):
            pass
    return True


def should_retry(exception: Exception) -> "bool | float":
    """Default retry policy, for idempotent requests.

    A float return value requests a specific wait time (seconds) before the
    next attempt; see `_retry_after_wait`.
    """
    kind = classify_failure(exception)
    if kind is FailureKind.REFUSED:
        return _retry_after_wait(exception.response)
    if kind in (
        FailureKind.NEVER_SENT,
        FailureKind.RESPONSE_LOST,
        FailureKind.SERVER_ERROR,
    ):
        return True
    if kind in (FailureKind.REJECTED, FailureKind.MALFORMED):
        return False
    # OTHER: retry any remaining httpx error (e.g. proxy or decoding
    # errors); never retry failures unrelated to HTTP.
    return isinstance(exception, httpx.HTTPError)


def should_retry_if_unprocessed(exception: Exception) -> "bool | float":
    """Retry policy for non-idempotent requests (e.g. appending table rows).

    Retry only when the failure guarantees that the server never received or
    processed the request: `NEVER_SENT` and `REFUSED` (see `FailureKind`).

    `RESPONSE_LOST` and `SERVER_ERROR` failures can occur *after* the server has
    fully processed the request; retrying would apply the mutation a second time
    (e.g. duplicate appended rows). Those errors are raised to the caller instead.
    """
    kind = classify_failure(exception)
    if kind is FailureKind.REFUSED:
        return _retry_after_wait(exception.response)
    return kind is FailureKind.NEVER_SENT


# Expose the timeout and max attempts as configurable via env vars. The rest of
# the parameters (wait_initial, wait_jitter, etc.) are intentionally not
# included here, for simplicity and to make it more difficult to configure
# clients to load the server too aggressively.
TILED_RETRY_ATTEMPTS = int(os.getenv("TILED_RETRY_ATTEMPTS", "10"))
TILED_RETRY_TIMEOUT = float(os.getenv("TILED_RETRY_TIMEOUT", "45.0"))

TILED_DEVICE_FLOW_ATTEMPTS = int(os.getenv("TILED_DEVICE_FLOW_ATTEMPTS", "100"))

_retry_logger = logging.getLogger("tiled.client")


class _LoggingAttempt:
    """Wraps a stamina ``Attempt`` to log retries to the ``tiled.client`` logger.

    Logging happens at DEBUG level so messages are suppressed by default and
    only appear when the user calls :func:`tiled.client.logger.show_logs`.

    Using a wrapper here — rather than a global stamina ``RetryHook`` — means
    tiled's retry logging is completely isolated: retries triggered by *other*
    libraries that also use stamina are not affected, and tiled's own retries
    are not routed through the global stamina hook machinery.
    """

    __slots__ = ("_attempt", "_context", "_standalone")

    def __init__(
        self, attempt: Any, context: Any = None, standalone: Any = None
    ) -> None:
        self._attempt = attempt
        self._context = context
        self._standalone = standalone

    @property
    def num(self):
        return self._attempt.num

    def __enter__(self):
        return self._attempt.__enter__()

    def __exit__(self, exc_type, exc_val, exc_tb):
        result = self._attempt.__exit__(exc_type, exc_val, exc_tb)
        # stamina returns True from __exit__ when it captures the exception.
        # Note that this happens for *every* captured exception, including
        # non-retryable ones that will be re-raised on the next iteration; it
        # does not by itself mean a retry has been scheduled.  We therefore only
        # log the failure here (for debugging) and leave the decision of whether
        # to show a retry indicator to retry_context, which knows -- by reaching
        # a later attempt -- that a retry genuinely occurred.
        if exc_val is not None and result:
            _retry_logger.debug(
                "Attempt %d failed with %r",
                self._attempt.num,
                exc_val,
            )
        return result


def retry_context(context=None, *, on=None):
    """Iterable that yields a context manager per retry attempt.

    The `on` parameter selects the retry predicate; it defaults to
    `should_retry`. Non-idempotent requests (e.g. appending rows) should pass
    `on=should_retry_if_unprocessed` so that errors which may have occurred
    after the server processed the request are not retried.
    """
    on = on if on is not None else should_retry
    # When no context is provided (e.g. from_any_uri probing the server before
    # a Context object exists), we still want to show the retry indicator.
    # Use a standalone indicator owned by this generator so cleanup is guaranteed.
    standalone = StandaloneRetryIndicator() if context is None else None
    it = stamina.retry_context(
        on=on,
        attempts=TILED_RETRY_ATTEMPTS,
        timeout=TILED_RETRY_TIMEOUT,
    ).__iter__()
    try:
        while True:
            try:
                attempt = next(it)
            except StopIteration:
                break
            except KeyboardInterrupt:
                # A KeyboardInterrupt raised during stamina's inter-attempt sleep
                # would normally be swallowed by tenacity.  Re-raise it here so
                # that Ctrl-C cancels all remaining retries immediately.
                raise
            if attempt.num > 1:
                # We only reach a second (or later) attempt when the previous
                # attempt failed with a *retryable* error and stamina scheduled
                # this retry.  Show the indicator here so it appears only when a
                # retry genuinely happens -- not for terminal, non-retryable
                # exceptions (e.g. a 404 or CannotRefreshAuthentication on first
                # login), which the attempt context manager also "captures"
                # before re-raising.
                _retry_logger.debug("Retrying (attempt %d)…", attempt.num)
                if context is not None:
                    context.signal_retry()
                elif standalone is not None:
                    standalone.show()
            yield _LoggingAttempt(attempt, context=context, standalone=standalone)
    finally:
        # Always clean up the retry indicator, whether the loop completed
        # normally, was interrupted, or raised an exception.
        if standalone is not None:
            standalone.reset()
        elif context is not None:
            context.signal_retry_resolved()


# Status codes with which the server reports that patch parameters conflict
# with the existing array (e.g. would overwrite without `extend=True`).
PATCH_CONFLICT_STATUS_CODES = (httpx.codes.BAD_REQUEST, httpx.codes.CONFLICT)


def patch_conflict_exception(status_code, body):
    """Translate a patch-conflict response into the exception to raise.

    A 409 (Conflict) maps to `Conflicts`; a 400 (Bad Request) maps to
    `ValueError`. The server's `detail` message is surfaced as-is: the server
    phrases it in interface-neutral terms (NB servers up to 0.2.24 phrase it
    in terms of URL query parameters).
    """
    exception_type = Conflicts if status_code == httpx.codes.CONFLICT else ValueError
    return exception_type(body.get("detail", "Array parameters conflict."))


@contextmanager
def translating_patch_conflicts():
    """Translate patch-conflict error responses into the exceptions to raise.

    Wraps the send of an array-like `patch` request.
    """
    try:
        yield
    except ClientError as err:
        if err.response.status_code in PATCH_CONFLICT_STATUS_CODES:
            raise patch_conflict_exception(
                err.response.status_code, err.response.json()
            ) from err
        raise


def resolve_api_key(uri: httpx.URL, api_key: "str | None") -> "str | None":
    """The API key to connect with: the one given, or one found elsewhere.

    The key is given explicitly or in the query of the URI (`?api_key=...`,
    so that a URI can be pasted as a whole). Giving it both ways is an error.
    When it is given neither way, the environment variable `TILED_API_KEY` is
    used, if it is set. The caller sends the key in a header and drops the
    URI's query: the server would accept the key in the query, but a header
    is a little more secure (e.g. not logged).
    """
    parsed_params = parse_qs(uri.query.decode())
    api_key_list = parsed_params.pop("api_key", None)
    if api_key_list is not None:
        if api_key is not None:
            raise ValueError(
                "api_key was provided as query parameter in URI and as keyword argument. Pick one."
            )
        if len(api_key_list) != 1:
            raise ValueError("Cannot handle two api_key query parameters")
        (api_key,) = api_key_list
    if api_key is None:
        # Check for an API key from the environment.
        api_key = os.getenv("TILED_API_KEY")
    return api_key


def split_node_uri(uri: httpx.URL) -> "tuple[httpx.URL, list[str]]":
    """Split the URI of a node into the URI of the API root and the node's path.

    For example, "https://example.com/api/v1/metadata/a/b/c" splits into
    "https://example.com/api/v1" and ["a", "b", "c"]. A URI that stops short
    of the API root is completed: "https://example.com" and
    "https://example.com/api" both give "https://example.com/api/v1".
    The query of the URI (e.g. `?api_key=...`) is kept.
    """
    node_path_parts: list[str] = []
    if "/metadata" in uri.path:
        api_path, _, node_path = uri.path.partition("/metadata")
        api_uri = uri.copy_with(path=api_path)
        node_path_parts.extend([segment for segment in node_path.split("/") if segment])
    # Below we handle the case where we are given *less* than the full URI
    # to the root endpoint. Here we are taking some care to plan for the case
    # where tiled is served at a sub-path, even though that is not yet supported
    # on the server side.
    elif "/api" not in uri.path:
        # Looks like we were given the root path (to the HTML landing page).
        path = uri.path
        if path.endswith("/"):
            path = path[:-1]
        api_uri = uri.copy_with(path=f"{path}/api/v1")
    elif "/v1" not in uri.path:
        # Looks like we were given the /api but no version.
        path = uri.path
        if path.endswith("/"):
            path = path[:-1]
        api_uri = uri.copy_with(path=f"{path}/v1")
    else:
        api_uri = uri
    return api_uri, node_path_parts


def node_uri(api_uri: httpx.URL, node_path_parts: Iterable[str]) -> str:
    """The URI of the item that describes the node at a path, via `/metadata`.

    `api_uri` ends with a slash. Each path segment is percent-encoded, so a
    key may hold characters that have a meaning in a URL, such as "#" or "?".
    """
    path = "/".join(quote(segment, safe="") for segment in node_path_parts)
    return f"{api_uri}metadata/{path}"


def collapse_key_segments(keys: Iterable[str]) -> tuple[str, ...]:
    """Normalize a lookup of one or more keys into a tuple of path segments.

    Each key may itself contain slashes (`node["a/b", "c"]` is equivalent to
    `node["a", "b", "c"]`); leading and trailing slashes are dropped.
    """
    return tuple("/".join(keys).strip("/").split("/"))


def send_request_draft(context, draft, *, indicator_context=None):
    """Send a `RequestDraft` through a context's HTTP client.

    The request is retried according to the draft's retry policy, and the
    returned response has been vetted by `handle_error`; HTTP errors surface
    as exceptions (after any retries the policy allows). `indicator_context`
    optionally routes the retry indicator through a `Context` shared with progress
    reporting (data-read paths); by default a standalone indicator is used.
    """

    def send_once():
        return context.http_client.request(
            draft.method,
            draft.url,
            params=draft.params,
            headers=draft.headers,
            content=draft.content,
        )

    if draft.retry_policy is RetryPolicy.NONE:
        return handle_error(send_once())
    on = (
        should_retry_if_unprocessed
        if draft.retry_policy is RetryPolicy.IF_UNPROCESSED
        else None
    )
    for attempt in retry_context(indicator_context, on=on):
        with attempt:
            return handle_error(send_once())


def should_poll_for_tokens(exception: Exception) -> bool:
    # Retry on transient network errors during device flow polling.
    if isinstance(exception, (httpx.ConnectError, httpx.TimeoutException)):
        return True
    return False


def polling_retry_context(timeout: float):
    for attempt in stamina.retry_context(
        on=should_poll_for_tokens,
        attempts=TILED_DEVICE_FLOW_ATTEMPTS,
        timeout=timeout,
    ):
        yield _LoggingAttempt(attempt)


class TiledResponse(httpx.Response):
    def json(self):
        if self.headers["Content-Type"] == MSGPACK_MIME_TYPE:
            return msgpack.unpackb(
                self.content,
                timestamp=3,  # Decode msgpack Timestamp as datetime.datetime object.
            )
        return super().json()


class UnknownStructureFamily(KeyError):
    pass


def resolve_export_format(file, format):
    """Resolve the export format from the target file when not given explicitly.

    The resulting value is interpreted by the server (see
    `tiled.media_type_registration`), which accepts a media type like
    "text/csv" or a file extension like "csv" (no dot). When `file` is a
    path, an unspecified format is inferred from its suffixes; a writeable
    buffer carries no name to infer from, so the format must be given.
    """
    if isinstance(format, str) and format.startswith("."):
        format = format[1:]  # e.g. ".csv" -> "csv"
    if format is None:
        if not isinstance(file, (str, Path)):
            raise ValueError("format must be specified when file is writeable buffer")
        format = ".".join(suffix[1:] for suffix in Path(file).suffixes)  # e.g. "csv"
    return format


def export_util(file, format, context, link, params, *, repeated_param=None):
    """
    Download client data in some format and write to a file.

    This is used by the export method on clients. It intended for internal use.

    Parameters
    ----------
    file: str, Path, or buffer
        Filepath or writeable buffer.
    format : str, optional
        If format is None and `file` is a filepath, the format is inferred
        from the name, like 'table.csv' implies format="text/csv". The format
        may be given as a file extension ("csv") or a media type ("text/csv").
    context : tiled.client.context.Context
        The connection through which to download.
    link: str
        URL to download full data
    params : dict
        Additional parameters for the request, which may be used to subselect
        or slice, for example.
    repeated_param : str, optional
        The name of one parameter in `params` whose (possibly many) values
        select a subset of the export (e.g. `field`). It is lifted out of the
        URL into the body of an equivalent POST when the URL would be too
        long; see `RequestDraft.get_or_post`.
    """
    if "format" in params:
        raise ValueError("params may not include 'format'. Use the format parameter.")
    format = resolve_export_format(file, format)
    if repeated_param is not None:
        params = dict(params)
        values = params.pop(repeated_param, None)
        draft = RequestDraft.get_or_post(
            link,
            repeated_param=repeated_param,
            values=values,
            params={"format": format, **params},
        )
    else:
        draft = RequestDraft("GET", link, params={"format": format, **params})
    content = send_request_draft(context, draft).read()
    if isinstance(file, (str, Path)):
        with open(file, "wb") as buffer:
            buffer.write(content)
    else:
        file.write(content)


def client_for_item(
    context: Any,
    structure_clients: Any,
    item: Any,
    structure: Any = None,
    include_data_sources: bool = False,
) -> Any:
    """
    Create an instance of the appropriate client class for an item.

    This is intended primarily for internal use and use by subclasses.
    """
    # The server can use specs to tell us that this is not just *any*
    # node/array/dataframe/etc. but that is matches a certain specification
    # for which there may be a special client available.
    # Check each spec in order for a matching structure client. Use the first
    # one we find. If we find no structure client for any spec, fall back on
    # the default for this structure family.
    specs = item["attributes"].get("specs", []) or []
    for spec in specs:
        class_ = structure_clients.get(spec["name"])
        if class_ is not None:
            break
    else:
        structure_family = item["attributes"]["structure_family"]
        try:
            class_ = structure_clients[structure_family]
        except KeyError:
            raise UnknownStructureFamily(structure_family) from None

    return class_(
        context=context,
        item=item,
        structure_clients=structure_clients,
        structure=structure,
        include_data_sources=include_data_sources,
    )


# These timeouts are really high, but in practice we find that
# ~100 MB chunks over very slow home Internet connections
# can bump into lower timeouts.
DEFAULT_TIMEOUT_PARAMS = {
    "connect": 5.0,
    "read": 30.0,
    "write": 30.0,
    "pool": 5.0,
}


def params_from_slice(slice: Any) -> dict[str, Any]:
    "Generate URL query param ?slice=... from Python slice object."
    params = {}
    if (slice is not None) and (slice is not ...):
        if isinstance(slice, (int, builtins.slice)):
            slice = [slice]
        slices = []
        for dim in slice:
            if isinstance(dim, builtins.slice):
                # slice(10, 50) -> "10:50"
                # slice(None, 50) -> ":50"
                # slice(10, None) -> "10:"
                # slice(None, None) -> ":"
                if (dim.step is not None) and dim.step != 1:
                    raise ValueError(
                        "Slices with a 'step' other than 1 are not supported."
                    )
                slices.append(
                    (str(dim.start) if dim.start else "")
                    + ":"
                    + (str(dim.stop) if dim.stop else "")
                )
            else:
                slices.append(str(int(dim)))
        params["slice"] = ",".join(slices)
    return params


class SerializableLock:
    """A Serializable per-process Lock

    Vendored from dask.utils because it is used parts of tiled that do not
    otherwise have a dask dependency.

    This wraps a normal ``threading.Lock`` object and satisfies the same
    interface.  However, this lock can also be serialized and sent to different
    processes.  It will not block concurrent operations between processes (for
    this you should look at ``multiprocessing.Lock`` or ``locket.lock_file``
    but will consistently deserialize into the same lock.
    So if we make a lock in one process::
        lock = SerializableLock()
    And then send it over to another process multiple times::
        bytes = pickle.dumps(lock)
        a = pickle.loads(bytes)
        b = pickle.loads(bytes)
    Then the deserialized objects will operate as though they were the same
    lock, and collide as appropriate.
    This is useful for consistently protecting resources on a per-process
    level.
    The creation of locks is itself not threadsafe.
    """

    _locks = WeakValueDictionary()
    token: Hashable
    lock: Lock

    def __init__(self, token=None):
        self.token = token or str(uuid.uuid4())
        if self.token in SerializableLock._locks:
            self.lock = SerializableLock._locks[self.token]
        else:
            self.lock = Lock()
            SerializableLock._locks[self.token] = self.lock

    def acquire(self, *args, **kwargs):
        return self.lock.acquire(*args, **kwargs)

    def release(self, *args, **kwargs):
        return self.lock.release(*args, **kwargs)

    def __enter__(self):
        self.lock.__enter__()

    def __exit__(self, *args):
        self.lock.__exit__(*args)

    def locked(self):
        return self.lock.locked()

    def __getstate__(self):
        return self.token

    def __setstate__(self, token):
        self.__init__(token)

    def __str__(self):
        return f"<{self.__class__.__name__}: {self.token}>"

    __repr__ = __str__


def get_asset_filepaths(node):
    """
    Given a node, return a list of filepaths of the data backing it.
    """
    filepaths = []
    for data_source in node.data_sources() or []:
        for asset in data_source.assets:
            # If, in the future, there are nodes with s3:// or other
            # schemes, path_from_uri will raise an exception here
            # because it cannot provide a filepath.
            filepaths.append(path_from_uri(asset.data_uri))
    return filepaths


def chunks_repr(chunks: Chunks) -> str:
    """A human-friendly representation of the chunks spec

    Avoids printing long line of repeated values when representing chunks
    for large arrays.
    """
    result = "("
    for dim in chunks:
        if len(dim) <= 5:
            # Short dimensions, e.g. (1, 1, 1)
            result += str(tuple(dim)) + ", "
        elif len(set(dim)) == 1:
            # All chunk sizes are the same, e.g. (1, 1, ..., 1)
            result += f"({dim[0]}, {dim[0]}, ..., {dim[0]}), "
        elif len(set(dim[:-1])) == 1:
            # All chunk sizes but the last are the same, e.g. (1, 1, ..., 1, 3)
            result += f"({dim[0]}, {dim[0]}, ..., {dim[0]}, {dim[-1]}), "
        else:
            # Mixed chunk sizes, e.g. (1, 2, 3, 4, 5)
            result += "variable, "
    result = result.rstrip(", ") + ")"
    return result


# The forms in which a caller may supply specs to the writing methods.
Specs = list[str] | list[Spec] | str | None


def normalize_specs(
    specs: "Specs | list[dict[str, Any]]",
) -> list[dict[str, Any]] | None:
    "Represent a list of Spec objects, strings, or dicts as a list of dicts."

    if specs is None:
        return None
    normalized_specs = []
    for spec in specs:
        if isinstance(spec, str):
            spec = Spec(spec)
        # Idempotent: already-normalized dicts pass through, so callers may
        # normalize independently without coordinating.
        normalized_specs.append(spec if isinstance(spec, dict) else asdict(spec))
    return normalized_specs


def apply_patch(doc, patch, content_type):
    "Apply a JSON patch (RFC 6902) or merge patch (RFC 7386) to `doc`."
    if content_type == patch_mimetypes.JSON_PATCH:
        return jsonpatch.apply_patch(doc=doc, patch=patch, in_place=False)
    if content_type == patch_mimetypes.MERGE_PATCH:
        return json_merge_patch.merge(doc, patch)
    raise ValueError(
        f"Unsupported patch type {content_type}. "
        f"Acceptable values are: {', '.join(patch_mimetypes)}."
    )


def normalize_specs_patch(specs_patch: list | None, content_type: str) -> list | None:
    """Normalize string specs inside a specs patch to `{"name", "version"}` dicts.

    The two patch representations carry specs differently: a merge patch
    lists the specs themselves (normalized by `normalize_specs`), while a
    JSON patch wraps each spec in an operation's `value`. A spec may be given
    as a string or as a `Spec`. The caller's patch is left as it is.
    """
    if specs_patch is None:
        return None
    if content_type == patch_mimetypes.MERGE_PATCH:
        return normalize_specs(specs_patch)
    normalized: list = []
    for spec_patch in specs_patch:
        value = spec_patch.get("value", None)
        if isinstance(value, str):
            value = Spec(value)
        if isinstance(value, Spec):
            spec_patch = {**spec_patch, "value": asdict(value)}
        normalized.append(spec_patch)
    return normalized


def slices_to_dask_chunks(slice_dict: Any, shape: tuple[int, ...]) -> Chunks:
    """Convert a dictionary mapping into Dask-style chunk representation

    For example, a dictionary in the form {index_tuple: list[NDSlice]} is
    converted into a tuple of tuples, one per axis.
    """

    # Collect chunk sizes per axis, keyed by axis index
    ndim = len(next(iter(slice_dict.keys())))
    axis_chunks = [defaultdict(int) for _ in range(ndim)]
    for idx, slc in slice_dict.items():
        shp = slc.shape_after_slice(shape)
        for ax in range(ndim):
            axis_chunks[ax][idx[ax]] = shp[ax]

    # Convert to ordered tuples (sorted by chunk index)
    dask_chunks = tuple(
        tuple(size for _, size in sorted(axis_dict.items()))
        for axis_dict in axis_chunks
    )

    return dask_chunks


def is_interactive():
    """Return True when running in an interactive Python session (REPL, IPython, Jupyter)."""
    import importlib.util

    if importlib.util.find_spec("IPython"):
        # IPython is installed
        from IPython import get_ipython

        if get_ipython():
            return True  # This Python process is an IPython process

    return hasattr(sys, "ps1")


def is_jupyter():
    """Return True when running inside a Jupyter notebook kernel."""
    import importlib.util

    if importlib.util.find_spec("IPython"):
        # IPython is installed
        from IPython import get_ipython

        if ip := get_ipython():
            if "ZMQInteractiveShell" in type(ip).__name__:
                return True

    return False


class ProgressState:
    """Holds progress bar state and retry indicator for fetch methods.

    Fetch methods call ``advance()`` after each successful request and
    ``show_retrying()`` / ``hide_retrying()`` around retries.
    """

    __slots__ = ("_progress", "_task_id", "_spinner", "_live", "_retrying")

    def __init__(self, progress, task_id, spinner):
        self._progress = progress
        self._task_id = task_id
        self._spinner = spinner
        self._live = None
        self._retrying = False

    def advance(self):
        """Advance the progress bar by one completed fetch."""
        self._progress.advance(self._task_id)

    def show_retrying(self):
        """Show a spinner below the progress bar indicating a retry is in progress."""
        if self._retrying:
            return
        self._retrying = True
        if self._live is not None:
            from rich.console import Group

            self._live.update(Group(self._progress, self._spinner))

    def hide_retrying(self):
        """Remove the retry spinner, restoring the progress bar only."""
        if not self._retrying:
            return
        self._retrying = False
        if self._live is not None:
            self._live.update(self._progress)


class StandaloneRetryIndicator:
    """Shows a spinner on stderr while retries are in progress.

    On a TTY or in a Jupyter notebook: starts a Rich ``Live`` spinner on first
    ``show()`` and stops it on ``reset()``.  The ``Live`` instance runs for the
    full retry duration — created once, never flickered — because the
    connection-retry path never interleaves with interactive prompts (auth
    prompts come only after a successful connection).

    On non-TTY stderr (CI, pipes): writes a plain "Retrying…" line once.

    Only operates from the main thread so dask worker threads never write to
    the terminal.
    """

    def __init__(self):
        self._showing = False
        self._live = None

    @staticmethod
    def _stderr_is_tty():
        return hasattr(sys.stderr, "isatty") and sys.stderr.isatty()

    def show(self):
        """Start the spinner (or print plain text) on first call; no-op thereafter."""
        import threading

        if threading.current_thread() is not threading.main_thread():
            return
        if self._showing:
            return
        self._showing = True
        if is_jupyter():
            try:
                import ipywidgets as widgets
                from IPython.display import display

                self._live = widgets.Label(value="⟳ Retrying…")
                display(self._live)
            except ImportError:
                sys.stderr.write("Retrying…\n")
                sys.stderr.flush()
        elif self._stderr_is_tty():
            from rich.console import Console
            from rich.live import Live
            from rich.spinner import Spinner

            console = Console(stderr=True, highlight=False)
            spinner = Spinner("dots", text="[yellow]Retrying…[/yellow]")
            self._live = Live(spinner, console=console, transient=True)
            self._live.start()
        else:
            sys.stderr.write("Retrying…\n")
            sys.stderr.flush()

    def reset(self):
        """Stop the spinner (or no-op on non-TTY)."""
        import threading

        if threading.current_thread() is not threading.main_thread():
            return
        if not self._showing:
            return
        self._showing = False
        if self._live is not None:
            if is_jupyter():
                try:
                    self._live.close()
                except Exception:
                    pass
            else:
                self._live.stop()
            self._live = None
