"""The ledger of deliberate surface divergences between the sync and async clients.

Two things are compared for each pair of twins: which public names exist, and
the signatures of the methods that both have. A divergence must be listed
here, with its reason, or the tests fail.
"""

import inspect

import pytest

from tiled.client.aio.array import AsyncArrayClient
from tiled.client.aio.awkward import AsyncAwkwardClient
from tiled.client.aio.bytes import AsyncBytesClient
from tiled.client.aio.container import AsyncContainer, AsyncDeepSearchResults
from tiled.client.aio.dataframe import AsyncDataFrameClient
from tiled.client.aio.ragged import AsyncRaggedClient
from tiled.client.aio.sparse import AsyncSparseClient
from tiled.client.array import ArrayClient
from tiled.client.awkward import AwkwardClient
from tiled.client.bytes import BytesClient
from tiled.client.container import Container, DeepSearchResults
from tiled.client.dataframe import DataFrameClient
from tiled.client.ragged import RaggedClient
from tiled.client.sparse import SparseClient

TWINS = {
    "array": (ArrayClient, AsyncArrayClient),
    "container": (Container, AsyncContainer),
    "dataframe": (DataFrameClient, AsyncDataFrameClient),
    "sparse": (SparseClient, AsyncSparseClient),
    "awkward": (AwkwardClient, AsyncAwkwardClient),
    "ragged": (RaggedClient, AsyncRaggedClient),
    "bytes": (BytesClient, AsyncBytesClient),
    "deep_search_results": (DeepSearchResults, AsyncDeepSearchResults),
}

# Sync operations that the async client deliberately lacks. If one of these
# gains an async counterpart, remove it here.
CUT_FROM_ASYNC = {
    "login",  # API-key auth only
    "logout",
    "metadata_revisions",
    "parent",
    "export",  # exporting (and progress bars)
    "raw_export",
    "subscribe",  # websockets
    "register",  # file-registration tooling; revisit if needed
}
SYNC_ONLY = {
    # dask: the sync non-dask ArrayClient inherits (and overrides with eager
    # versions) the dask client's surface. The public block methods exist to
    # support dask, so the async clients omit them; chunked uploads use the
    # private `_write_block` internally.
    "array": {"compute", "read_block", "write_block"},
    # The async container is not a Mapping: no indexer views; the entry-point
    # registry is module-level (aio.dispatch), not class-level; and the
    # deprecated `write_dataframe` alias is deliberately not carried over
    # (use `write_table`).
    "container": {
        "STRUCTURE_CLIENTS_FROM_ENTRYPOINTS",
        "discover_clients_from_entrypoints",
        "items_indexer",
        "keys_indexer",
        "values_indexer",
        "write_dataframe",
    },
    "dataframe": set(),
    "sparse": {"read_block", "write_block"},
    "awkward": set(),
    "ragged": {"write_block"},
    "bytes": set(),
    "deep_search_results": set(),
}
ASYNC_ONLY = {
    "array": set(),
    # Explicit coroutines replacing the Mapping dunders.
    "container": {"len", "lookup"},
    "dataframe": set(),
    "sparse": set(),
    "awkward": set(),
    "ragged": set(),
    "bytes": set(),
    "deep_search_results": {"len", "lookup"},
}
# Methods that both twins have, with deliberately different parameters.
SIGNATURE_DIVERGENCES = {
    # The sync views are sliceable and page as they are sliced; the async
    # iterators take the page size as an argument instead.
    "container": {
        "keys",
        "values",
        "items",
        # The sync method also accepts the name of a registry ("numpy",
        # "dask") as `structure_clients`; the async client has one registry.
        "new_variation",
    },
    "deep_search_results": {"keys", "values", "items"},
}


def public_surface(cls):
    return {name for name in dir(cls) if not name.startswith("_")}


def parameters(function):
    "The parameters of a callable as (name, kind, default), without annotations."
    return [
        (parameter.name, parameter.kind, parameter.default)
        for parameter in inspect.signature(function).parameters.values()
    ]


@pytest.mark.parametrize("family", list(TWINS))
def test_surface_parity(family):
    """The async twins track the sync surface, minus documented divergences.

    Adding a public name to one twin only must update the ledger above.
    """
    sync_cls, async_cls = TWINS[family]
    sync_surface = public_surface(sync_cls)
    async_surface = public_surface(async_cls)
    expected_sync_only = (CUT_FROM_ASYNC & sync_surface) | SYNC_ONLY[family]
    assert sync_surface - async_surface == expected_sync_only
    assert async_surface - sync_surface == ASYNC_ONLY[family]


@pytest.mark.parametrize("family", list(TWINS))
def test_signature_parity(family):
    """Methods that both twins have take the same parameters.

    The twins may differ in being a coroutine; they may not differ in
    parameter names, kinds, or defaults, unless the ledger above says so.
    """
    sync_cls, async_cls = TWINS[family]
    diverging = set()
    for name in public_surface(sync_cls) & public_surface(async_cls):
        sync_member = inspect.getattr_static(sync_cls, name)
        async_member = inspect.getattr_static(async_cls, name)
        if not (inspect.isfunction(sync_member) and inspect.isfunction(async_member)):
            continue  # properties and class attributes
        if parameters(sync_member) != parameters(async_member):
            diverging.add(name)
    assert diverging == SIGNATURE_DIVERGENCES.get(family, set())
