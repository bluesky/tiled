"""EXPERIMENTAL: the default registry of asynchronous structure clients.

Dispatch itself is shared with the synchronous client
(`tiled.client.utils.client_for_item`): an item's specs are checked first
(the most specific signal), then its structure family. Only the registry
differs. Third-party packages may register async structure clients under
the `tiled.structure_client_async` entry-point group, keyed by spec or
structure family name.
"""

from __future__ import annotations

import importlib
from collections.abc import Callable
from functools import cache, partial
from typing import Any

from ...structures.core import StructureFamily
from ...utils import OneShotCachedMap

# The module and class of the client for each structure family, and for the
# "composite" spec: a composite node is a container with that spec, and specs
# are checked before the structure family.
_BUILTIN_CLIENTS = {
    StructureFamily.array: ("array", "AsyncArrayClient"),
    StructureFamily.awkward: ("awkward", "AsyncAwkwardClient"),
    StructureFamily.bytes: ("bytes", "AsyncBytesClient"),
    StructureFamily.container: ("container", "AsyncContainer"),
    StructureFamily.ragged: ("ragged", "AsyncRaggedClient"),
    StructureFamily.sparse: ("sparse", "AsyncSparseClient"),
    StructureFamily.table: ("dataframe", "AsyncDataFrameClient"),
    "composite": ("container", "AsyncCompositeClient"),
}


def _import(module_name: str, class_name: str) -> Any:
    module = importlib.import_module(f"..{module_name}", __name__)
    return getattr(module, class_name)


@cache
def default_structure_clients() -> OneShotCachedMap[str, Any]:
    """The default mapping of structure family / spec name to async client class.

    Each class is imported when it is first looked up.
    """
    import entrypoints

    mapping: dict[str, Callable[[], Any]] = {
        name: partial(_import, *location) for name, location in _BUILTIN_CLIENTS.items()
    }
    for name, entrypoint in entrypoints.get_group_named(
        "tiled.structure_client_async"
    ).items():
        mapping[name] = entrypoint.load
    return OneShotCachedMap(mapping)
