"""EXPERIMENTAL: the connection object of the asynchronous client.

`AsyncContext` is the async counterpart of `tiled.client.context.Context`:
it wraps one `httpx.AsyncClient` and is the single I/O choke point through
which every request of every async client instance is sent (`send`). It is
deliberately smaller than its synchronous counterpart: API-key
authentication only, no token refresh, no HTTP response cache, and no
interactive login.

Construction performs no I/O. Use `await AsyncContext.connect(...)` (or the
package-level `from_uri`), which fetches the server description before
handing the context out, preferably as an async context manager:

>>> async with await AsyncContext.connect("https://tiled.example.com") as context:
...     ...
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Coroutine, Generator, Iterable
from typing import Any, NoReturn

import httpx2 as httpx
import stamina
from pydantic import TypeAdapter

from ...schemas import About
from ...utils import UNSET
from .._protocol.request import RequestDraft, RetryPolicy, draft_request_get_item
from ..context import IN_PROCESS_APP_URI, MAX_CONCURRENT_CONNECTIONS, USER_AGENT
from ..decoders import SUPPORTED_DECODERS
from ..logger import (
    collect_request,
    collect_response,
    log_request,
    log_response,
    logger,
)
from ..utils import (
    DEFAULT_TIMEOUT_PARAMS,
    TILED_RETRY_ATTEMPTS,
    TILED_RETRY_TIMEOUT,
    TiledResponse,
    _LoggingAttempt,
    handle_error,
    inject_trace_context,
    resolve_api_key,
    should_retry,
    should_retry_if_unprocessed,
    split_node_uri,
)


async def _inject_trace_context(request: httpx.Request) -> None:
    "Send the trace context of the application, as the synchronous client does."
    inject_trace_context(request)


async def _log_request(request: httpx.Request) -> None:
    "Report a request to `tiled.client.logger`, as the synchronous transport does."
    log_request(request)
    collect_request(request)


async def _log_response(response: httpx.Response) -> None:
    "Report a response to `tiled.client.logger`, as the synchronous transport does."
    log_response(response)
    collect_response(response)


class _RetryContext:
    "The async iterator behind `retry_context`."

    def __init__(self, on: Callable[[Exception], bool | float]) -> None:
        self._attempts = stamina.retry_context(
            on=on, attempts=TILED_RETRY_ATTEMPTS, timeout=TILED_RETRY_TIMEOUT
        ).__aiter__()

    def __aiter__(self) -> _RetryContext:
        return self

    async def __anext__(self) -> _LoggingAttempt:
        attempt = await self._attempts.__anext__()
        if attempt.num > 1:
            logger.debug("Retrying (attempt %d)…", attempt.num)
        return _LoggingAttempt(attempt)


def retry_context(on: Callable[[Exception], bool | float]) -> _RetryContext:
    """Iterate over one context manager per attempt, retrying as `on` decides.

    The async counterpart of `tiled.client.utils.retry_context`: the same
    limits on attempts and time, and the same DEBUG messages on the
    `tiled.client` logger for a failed attempt and for a retry.

    >>> async for attempt in retry_context(should_retry):
    ...     with attempt:
    ...         response = await ...
    """
    return _RetryContext(on)


async def _prefer_https(uri: httpx.URL, timeout: httpx.Timeout) -> httpx.URL:
    """Return the HTTPS address that a plain-HTTP URI redirects to, if any.

    A server that serves HTTPS answers plain HTTP with a redirect. The probe
    carries no credentials, so an API key is not sent over plain HTTP to such
    a server. Only one redirect is considered, and only to the same host.
    Without such a redirect, the URI is returned as it is.
    """
    async for attempt in retry_context(should_retry):
        with attempt:
            async with httpx.AsyncClient(timeout=timeout) as probe:
                response = await probe.get(uri.copy_with(query=None))
    if response.is_redirect:
        redirect_uri = httpx.URL(response.headers["location"])
        if redirect_uri.scheme == "https" and redirect_uri.host == uri.host:
            return redirect_uri.copy_with(query=uri.query)
    return uri


class AsyncContext:
    """Wrap an `httpx.AsyncClient` with API-key auth, throttling, and retries.

    Not constructed directly in typical use; see `connect` and `from_app`.

    The API key may be given as `api_key`, in the query of the URI
    (`?api_key=...`), or in the environment variable `TILED_API_KEY`, as for
    the synchronous `Context`. It is sent in a header.
    """

    def __init__(
        self,
        uri: str | httpx.URL,
        *,
        api_key: str | None = None,
        app: Any | None = None,
        timeout: httpx.Timeout | None = None,
        verify: bool = True,
        max_connections: int = MAX_CONCURRENT_CONNECTIONS,
    ) -> None:
        if max_connections < 1:
            raise ValueError("max_connections must be at least 1")
        # The uri is expected to reach the root API route.
        uri = httpx.URL(uri)
        api_key = resolve_api_key(uri, api_key)
        path = uri.path
        if not path.endswith("/"):
            path = f"{path}/"
        # Drop the query (which may hold the API key) and any fragment.
        self.api_uri = uri.copy_with(path=path, query=None, fragment=None)
        headers = {
            "user-agent": USER_AGENT,
            "accept-encoding": ", ".join(
                key for key in SUPPORTED_DECODERS if key != "identity"
            ),
        }
        if timeout is None:
            timeout = httpx.Timeout(**DEFAULT_TIMEOUT_PARAMS)
        client_kwargs: dict[str, Any] = {}
        if app is not None:
            # Dispatch requests to an in-process ASGI app. Note that the app's
            # lifespan is not run by the transport; see `from_app`.
            client_kwargs["transport"] = httpx.ASGITransport(app=app)
        else:
            # No explicit transport: httpx then honors the proxy settings of
            # the environment (`HTTP_PROXY` and the like).
            client_kwargs["verify"] = verify
            client_kwargs["limits"] = httpx.Limits(
                max_connections=max_connections,
                max_keepalive_connections=max_connections,
            )
        self.http_client = httpx.AsyncClient(
            headers=headers,
            timeout=timeout,
            follow_redirects=True,
            event_hooks={
                "request": [_inject_trace_context, _log_request],
                "response": [_log_response],
            },
            **client_kwargs,
        )
        self._set_api_key(api_key)
        self.max_connections = max_connections
        # Cap the number of requests in flight at once. Fan-outs additionally
        # go through `gather`, which starts at most this many at a time.
        self._semaphore = asyncio.Semaphore(max_connections)
        # Optionally set by `from_app`; entered/exited with this context.
        self._lifespan_context: Any | None = None
        # Fetched by `connect`/`from_app` before the context is handed out.
        self.server_info: About | None = None

    @classmethod
    async def connect(
        cls,
        uri: str | httpx.URL,
        *,
        api_key: str | None = None,
        timeout: httpx.Timeout | None = None,
        verify: bool = True,
        max_connections: int = MAX_CONCURRENT_CONNECTIONS,
    ) -> AsyncContext:
        """Construct a context and fetch the server description.

        `uri` may address the server, its API root, or a node, as for the
        synchronous client: "https://example.com", "https://example.com/api/v1"
        and "https://example.com/api/v1/metadata/a/b" all connect to the same
        server. A plain-HTTP URI is upgraded to HTTPS if the server redirects
        to it.

        The returned context is ready for use and should be closed when done,
        most easily by using it as an async context manager.
        """
        uri = httpx.URL(uri)
        # Fail before any request if the key is given both ways.
        resolve_api_key(uri, api_key)
        if uri.scheme == "http":
            uri = await _prefer_https(
                uri, timeout or httpx.Timeout(**DEFAULT_TIMEOUT_PARAMS)
            )
        api_uri, _ = split_node_uri(uri)
        context = cls(
            api_uri,
            api_key=api_key,
            timeout=timeout,
            verify=verify,
            max_connections=max_connections,
        )
        try:
            await context._fetch_server_info()
        except BaseException:
            await context.aclose()
            raise
        return context

    @classmethod
    async def from_app(
        cls,
        app: Any,
        *,
        api_key: Any = UNSET,
        uri: str = IN_PROCESS_APP_URI,
        run_lifespan: bool = True,
    ) -> AsyncContext:
        """Construct a context around an in-process ASGI app. Primarily for testing.

        Unless `run_lifespan` is False, the app's lifespan (startup/shutdown
        events, which e.g. initialize the catalog database) is entered here
        and exited when this context is closed. Pass `run_lifespan=False`
        when the app's lifespan is already running elsewhere. An app has one
        lifespan: two contexts that each run it would shut the app down under
        each other.
        """
        context = cls(uri, app=app)
        try:
            if run_lifespan:
                lifespan_context = app.router.lifespan_context(app)
                await lifespan_context.__aenter__()
                context._lifespan_context = lifespan_context
            await context._fetch_server_info()
        except BaseException:
            await context.aclose()
            raise
        if api_key is UNSET:
            api_key = None
            assert context.server_info is not None
            if not context.server_info.authentication.providers:
                # A single-user server: use the API key of the app. On a
                # multi-user server that key is not valid.
                from ...server.settings import get_settings

                settings = app.dependency_overrides[get_settings]()
                api_key = settings.single_user_api_key or None
        # An explicit None means no key, whatever `TILED_API_KEY` holds.
        context._set_api_key(api_key)
        return context

    def _set_api_key(self, api_key: str | None) -> None:
        "Send the API key in a header with each request, or no key if None."
        if api_key is None:
            self.http_client.headers.pop("Authorization", None)
        else:
            self.http_client.headers["Authorization"] = f"Apikey {api_key}"

    async def _fetch_server_info(self) -> None:
        response = await self.send(draft_request_get_item(str(self.api_uri)))
        self.server_info = TypeAdapter(About).validate_python(response.json())

    async def __aenter__(self) -> AsyncContext:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        "Close the HTTP client (and the in-process app's lifespan, if any)."
        try:
            await self.http_client.aclose()
        finally:
            # Exit the lifespan even if closing the HTTP client failed.
            if self._lifespan_context is not None:
                lifespan, self._lifespan_context = self._lifespan_context, None
                await lifespan.__aexit__(None, None, None)

    def __repr__(self) -> str:
        return f"<{type(self).__name__} {self.api_uri}>"

    def __reduce__(self) -> NoReturn:
        raise TypeError(
            "AsyncContext (and the async clients built on it) cannot be "
            "pickled: it owns an asyncio-bound HTTP client tied to the "
            "running event loop. Reconnect in the target process instead."
        )

    async def _send_once(self, draft: RequestDraft) -> httpx.Response:
        "Send one request (one attempt) and check for errors."
        async with self._semaphore:
            response = await self.http_client.request(
                draft.method,
                draft.url,
                params=draft.params,
                headers=draft.headers,
                content=draft.content,
            )
        # Make `.json()` msgpack-aware, as the synchronous transport does.
        response.__class__ = TiledResponse
        return handle_error(response)

    async def send(self, draft: RequestDraft) -> httpx.Response:
        """Send a `RequestDraft`, retrying according to its retry policy.

        The single I/O choke point for async clients: the async counterpart
        of `tiled.client.utils.send_request_draft`. The returned response has
        been vetted by `handle_error`; HTTP errors surface as exceptions
        (after any retries the draft's policy allows). Concurrent sends are
        bounded by the context's connection limit. Failed attempts and retries
        are logged to the `tiled.client` logger at DEBUG level.
        """
        if draft.retry_policy is RetryPolicy.NONE:
            return await self._send_once(draft)
        on = (
            should_retry_if_unprocessed
            if draft.retry_policy is RetryPolicy.IF_UNPROCESSED
            else should_retry
        )
        async for attempt in retry_context(on):
            with attempt:
                response = await self._send_once(draft)
        return response

    async def gather(self, coroutines: Iterable[Coroutine[Any, Any, Any]]) -> list[Any]:
        """Await the coroutines concurrently and return their results, in order.

        This is how the clients fan out one operation into many requests. It
        differs from `asyncio.gather` in two ways:

        - At most `max_connections` coroutines run at a time, and `coroutines`
          is consumed lazily, so a coroutine is created only when a slot is
          free. What a coroutine builds before its request is sent (e.g. the
          encoded body of one block of an upload) is therefore not held in
          memory for the whole fan-out.
        - If one coroutine fails, no further coroutine is started, and the
          running ones are cancelled and awaited before the exception
          propagates. No request of a failed operation keeps running in the
          background.
        """
        pending = enumerate(coroutines)
        results: dict[int, Any] = {}
        failed = False

        async def worker() -> None:
            # The workers share one iterator. That is safe: nothing is awaited
            # between taking a coroutine and starting it.
            nonlocal failed
            try:
                while not failed and (job := next(pending, None)) is not None:
                    index, coroutine = job
                    results[index] = await coroutine
            except BaseException:
                failed = True
                raise

        workers = [asyncio.ensure_future(worker()) for _ in range(self.max_connections)]
        try:
            await asyncio.gather(*workers)
        except BaseException:
            failed = True
            for task in workers:
                task.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
            # Close the coroutines that are not going to run, so that Python
            # does not warn that they were never awaited. A generator is
            # closed instead: it has not created the rest.
            if isinstance(coroutines, Generator):
                coroutines.close()
            for _, coroutine in pending:
                coroutine.close()
            raise
        return [results[index] for index in range(len(results))]
