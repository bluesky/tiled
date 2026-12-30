"""EXPERIMENTAL: entry points for connecting an asynchronous client."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import httpx2 as httpx

from ...utils import UNSET
from .._protocol.node import draft_request_refresh_node
from ..context import MAX_CONCURRENT_CONNECTIONS
from ..utils import client_for_item, node_uri, split_node_uri
from .context import AsyncContext
from .dispatch import default_structure_clients


def _check_structure_clients(structure_clients: Any) -> None:
    "Reject the name of a registry of the synchronous client."
    if isinstance(structure_clients, str):
        raise ValueError(
            f"structure_clients={structure_clients!r} names a registry of the "
            "synchronous client. Pass a mapping of spec or structure family "
            "names to async client classes, or None for the default."
        )


async def from_uri(
    uri: str | httpx.URL,
    *,
    api_key: str | None = None,
    structure_clients: Mapping[str, Any] | None = None,
    include_data_sources: bool = False,
    timeout: httpx.Timeout | None = None,
    verify: bool = True,
    max_connections: int = MAX_CONCURRENT_CONNECTIONS,
) -> Any:
    """Connect to a Node on a local or remote server, asynchronously.

    `uri` may address the server ("https://tiled.example.com"), its API root
    (".../api/v1"), or a node (".../api/v1/metadata/a/b"), as for the
    synchronous `from_uri`. The API key may be given as `api_key`, in the
    query of the URI (`?api_key=...`), or in the environment variable
    `TILED_API_KEY`.

    The returned client holds the connection open; close it by closing its
    context (`await client.context.aclose()`), most easily by using the
    client's context as an async context manager:

    >>> client = await from_uri("https://tiled.example.com", api_key=...)
    >>> async with client.context:
    ...     ...
    """
    _check_structure_clients(structure_clients)
    _, node_path_parts = split_node_uri(httpx.URL(uri))
    context = await AsyncContext.connect(
        uri,
        api_key=api_key,
        timeout=timeout,
        verify=verify,
        max_connections=max_connections,
    )
    try:
        return await from_context(
            context,
            structure_clients=structure_clients,
            node_path_parts=node_path_parts,
            include_data_sources=include_data_sources,
        )
    except BaseException:
        await context.aclose()
        raise


async def from_app(
    app: Any,
    *,
    api_key: Any = UNSET,
    structure_clients: Mapping[str, Any] | None = None,
    include_data_sources: bool = False,
    run_lifespan: bool = True,
) -> Any:
    "Connect to a Node of an in-process ASGI app, asynchronously. For testing."
    _check_structure_clients(structure_clients)
    context = await AsyncContext.from_app(
        app, api_key=api_key, run_lifespan=run_lifespan
    )
    try:
        return await from_context(
            context,
            structure_clients=structure_clients,
            include_data_sources=include_data_sources,
        )
    except BaseException:
        await context.aclose()
        raise


async def from_context(
    context: AsyncContext,
    *,
    structure_clients: Mapping[str, Any] | None = None,
    node_path_parts: list[str] | None = None,
    include_data_sources: bool = False,
) -> Any:
    """Build a client for the node at `node_path_parts` (default: the root node).

    `structure_clients` maps a spec or structure family name to an async
    client class. By default the registry of `tiled.client.aio.dispatch` is
    used. The async client has this one registry: the names "numpy" and
    "dask", which select a registry of the synchronous client, do not apply.
    """
    _check_structure_clients(structure_clients)
    if structure_clients is None:
        structure_clients = default_structure_clients()
    draft = draft_request_refresh_node(
        node_uri(context.api_uri, node_path_parts or []), include_data_sources
    )
    content = (await context.send(draft)).json()
    return client_for_item(
        context,
        structure_clients,
        content["data"],
        include_data_sources=include_data_sources,
    )
