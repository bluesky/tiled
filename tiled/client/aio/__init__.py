"""EXPERIMENTAL: an asynchronous Tiled client.

This package provides async counterparts to the synchronous client classes,
built on the same pure protocol layer (`tiled.client._protocol`): every
request builder, response parser, and failure predicate is shared; only
the I/O shells differ. The public API shape mirrors the synchronous client
where asyncio allows, with these deliberate differences:

- Connecting is explicit and awaited: `await AsyncContext.connect(...)`,
  or the `from_uri` / `from_app` coroutines. Close the connection by
  closing the client's context (`async with client.context:` or
  `await client.context.aclose()`).

- `AsyncContainer` is not a `Mapping` (dunder protocols cannot await):
  use `await container.lookup(key)` (or `get`, which returns a default
  for a missing key), `async for key in container`, and the `keys()` /
  `values()` / `items()` async iterators.

- Reads return in-memory structures (numpy, pandas, ...): there is no dask
  integration. Multi-request reads are fetched concurrently, bounded by
  the context's connection limit (`AsyncContext.gather`).

The async client supports API-key authentication only. It has no HTTP
response cache, interactive login, progress bars, pickling, or websocket
subscriptions.

The client classes are importable from this package by name (e.g.
`from tiled.client.aio import AsyncContainer`). Each is imported on first
access, so that importing the package does not import numpy, pandas and the
like. For the same reason they are not part of `__all__`.
"""

import importlib
from typing import Any

from .constructors import from_app, from_context, from_uri
from .context import AsyncContext

# The client classes and the modules that define them.
_LAZY_EXPORTS = {
    "AsyncArrayClient": "array",
    "AsyncAwkwardClient": "awkward",
    "AsyncBaseClient": "base",
    "AsyncBytesClient": "bytes",
    "AsyncCompositeClient": "container",
    "AsyncContainer": "container",
    "AsyncDataFrameClient": "dataframe",
    "AsyncDeepSearchResults": "container",
    "AsyncRaggedClient": "ragged",
    "AsyncSparseClient": "sparse",
}

__all__ = ["AsyncContext", "from_app", "from_context", "from_uri"]


def __getattr__(name: str) -> Any:
    if name in _LAZY_EXPORTS:
        module = importlib.import_module(f".{_LAZY_EXPORTS[name]}", __name__)
        return getattr(module, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
