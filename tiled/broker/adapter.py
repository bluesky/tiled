"""A data adapter that forwards storage-touching calls to a broker.

``BrokeredAdapter`` satisfies the data-adapter protocol in
``tiled/adapters/protocols.py`` (``AnyAdapter``). It is constructed from a
:class:`~tiled.server.schemas.DataSource` *descriptor* -- mimetype, parameters,
props, assets, and the cached structure -- and opens **no** files itself. Every
call that would read from storage becomes a ticket executed by a broker (for
example :class:`~tiled.broker.user_subprocess_broker.UserSubprocessBroker`, which
runs it in a worker as the target uid).

This module is **tree-adapter agnostic**: it depends only on a
``DataSource``-like descriptor and an :class:`~tiled.broker._brokers.AbstractBroker`.
Any tree adapter can use :func:`wrap_if_brokered` to obtain a proxy.

Non-I/O calls (``structure``, ``specs``, ``metadata``) are answered from the
descriptor, so the common metadata path stays in-process.
"""

from __future__ import annotations

from typing import Any

from ..structures.core import StructureFamily
from ._brokers import AbstractBroker, BrokerUnsupportedError
from .policy import current_credentials
from .types import Ticket


class BrokeredAdapter:
    """Proxy a data source's reads and writes through a broker."""

    def __init__(
        self,
        broker: AbstractBroker,
        data_source,
        *,
        metadata=None,
        specs=None,
        adapter=None,
        adapter_parameters=None,
        allowed_roots=None,
        writable_roots=None,
    ):
        self._broker = broker
        self._data_source = data_source
        self._metadata = metadata if metadata is not None else {}
        self._specs = specs or []
        self._adapter = adapter
        self._adapter_parameters = adapter_parameters or {}
        self._allowed_roots = tuple(str(root) for root in (allowed_roots or ()))
        self._writable_roots = tuple(str(root) for root in (writable_roots or ()))
        self.structure_family = StructureFamily(data_source.structure_family)
        # `specs` is an *attribute*: the server reads ``entry.specs`` (a
        # sequence), matching ``CatalogNodeAdapter``. ``structure`` and
        # ``metadata`` remain *methods*, also matching the catalog.
        self.specs = self._specs

    # ---- descriptor-only, no I/O ------------------------------------ #
    def structure(self):
        return self._data_source.structure

    def metadata(self):
        return self._metadata

    @property
    def dims(self):
        structure = self.structure()
        return getattr(structure, "dims", None)

    # ---- ticket construction ---------------------------------------- #
    def _make_ticket(self, op: str, *args, **kwargs) -> Ticket:
        specs = [s.model_dump() for s in (self._specs or [])]
        return Ticket(
            # The pydantic server schema dumps in `structures.DataSource.from_json`
            # shape, preserving the real asset parameters for the worker.
            data_source=self._data_source.model_dump(mode="json"),
            # The adapter class the server resolved (custom adapters included),
            # and the exact kwargs it would build it with. The worker builds the
            # same adapter the same way, so both sides agree.
            adapter=self._adapter,
            adapter_parameters=self._adapter_parameters,
            allowed_roots=self._allowed_roots,
            writable_roots=self._writable_roots,
            metadata=self._metadata,
            specs=specs,
            op=op,
            args=tuple(args),
            kwargs=kwargs,
        )

    async def _run(self, op: str, *args, payload: Any = None, **kwargs) -> Any:
        ticket = self._make_ticket(op, *args, **kwargs)
        credentials = current_credentials.get()
        return await self._broker.execute(ticket, credentials, payload)

    # ---- reads (async, like the catalog wrappers) -------------------- #
    async def read(self, *args, **kwargs):
        # A container's `read()` yields the container itself (the adapter), not
        # data: the serializer then walks it via `keys()`/`items()`/`get()`,
        # each of which is a gated broker call. Mirror the concrete adapters
        # (e.g. `HDF5Adapter.read(None)` returns ``self``) instead of trying to
        # send a live adapter across the wire.
        if self.structure_family is StructureFamily.container:
            return self
        return await self._run("read", *args, **kwargs)

    async def read_block(self, *args, **kwargs):
        return await self._run("read_block", *args, **kwargs)

    async def read_partition(self, *args, **kwargs):
        return await self._run("read_partition", *args, **kwargs)

    async def get(self, *args, **kwargs):
        # A container `get(key)` yields a child adapter; anything else yields
        # values (a table column, a sparse entry). The worker tells them apart
        # by returning a descriptor for a container and the values otherwise.
        from ..adapters.array import ArrayAdapter

        result = await self._run("get", *args, **kwargs)
        if result is None:
            return None
        if isinstance(result, dict) and result.get("inline"):
            # A self-contained child (in-memory, no file to gate): rebuild it as
            # a real in-process adapter rather than proxying it.
            return _adapter_from_inline(result)
        if self.structure_family is StructureFamily.container:
            return self._wrap_child(result)
        return ArrayAdapter.from_array(result)

    @staticmethod
    def _structure_for(family, structure):
        "Materialize a structure dict into a ``Structure`` object."
        from ..structures.core import STRUCTURE_TYPES

        if structure is None or not isinstance(structure, dict):
            return structure
        return STRUCTURE_TYPES[family].from_json(structure)

    def _wrap_child(self, descriptor):
        """Wrap a container child descriptor in a new brokered proxy.

        The worker returned the child's structure family, structure, and any
        parameters that address it (e.g. an HDF5 ``dataset`` path). The child
        shares the parent's assets, so it is rebuilt as a data source over the
        same URIs with the child's parameters merged in.
        """
        data_source = self._data_source.model_copy(
            update={
                "structure_family": StructureFamily(descriptor["structure_family"]),
                "structure": self._structure_for(
                    StructureFamily(descriptor["structure_family"]),
                    descriptor["structure"],
                ),
                "parameters": {
                    **self._data_source.parameters,
                    **descriptor.get("parameters", {}),
                },
            }
        )
        # The child may use a different adapter than the parent (e.g. a SPEC
        # scan child vs. the file container). The worker reports it; use it when
        # present, otherwise inherit the parent's adapter and merge the child's
        # addressing parameters into the kwargs.
        adapter = descriptor.get("adapter") or self._adapter
        child_adapter_parameters = descriptor.get("adapter_parameters")
        if child_adapter_parameters is None:
            child_adapter_parameters = {
                **self._adapter_parameters,
                **descriptor.get("parameters", {}),
            }
        child_specs = descriptor.get("specs")
        if child_specs is None:
            child_specs = self._specs
        else:
            from ..structures.core import Spec

            child_specs = [Spec.from_json(spec) for spec in child_specs]
        return BrokeredAdapter(
            self._broker,
            data_source,
            metadata=descriptor.get("metadata", self._metadata),
            specs=child_specs,
            adapter=adapter,
            adapter_parameters=child_adapter_parameters,
            allowed_roots=self._allowed_roots,
            writable_roots=self._writable_roots,
        )

    # ---- container navigation (delegated to the worker) -------------- #
    # A brokered container is async. The server already supports an async
    # container: it dispatches on ``hasattr(tree, "keys_page")`` etc. and awaits
    # them (exactly as it does for ``CatalogContainerAdapter``). By presenting the
    # same async surface, a brokered container needs *no* changes in
    # ``server/core.py`` -- it takes the same branch a catalog container does.
    async def keys(self):
        return await self._run("keys")

    async def items(self):
        keys = await self._run("keys")
        items = []
        for key in keys:
            items.append((key, await self.get(key)))
        return items

    async def keys_range(self, offset: int = 0, limit: int | None = None):
        keys = await self.keys()
        return (
            list(keys)[offset:]
            if limit is None
            else list(keys)[offset : offset + limit]
        )

    async def items_range(self, offset: int = 0, limit: int | None = None):
        keys = await self.keys_range(offset=offset, limit=limit)
        return [(key, await self.get(key)) for key in keys]

    async def keys_page(self, cursor: int | None = None, limit: int | None = None):
        # Positional pagination over an adapter-managed order: the same
        # convention `CatalogContainerAdapter` uses for external data sources.
        start = (cursor + 1) if cursor is not None else 0
        keys = await self.keys_range(start, limit)
        next_cursor = (start + len(keys) - 1) if len(keys) == limit else None
        return keys, next_cursor

    async def items_page(self, cursor: int | None = None, limit: int | None = None):
        start = (cursor + 1) if cursor is not None else 0
        items = await self.items_range(start, limit)
        next_cursor = (start + len(items) - 1) if len(items) == limit else None
        return items, next_cursor

    async def cursor_for_offset(self, offset: int) -> int | None:
        return None if offset == 0 else offset - 1

    async def exact_len(self):
        return len(await self.keys())

    async def lbound_len(self, threshold: int) -> int:
        # Count only up to threshold + 1 so a large file-backed container is
        # not fully materialized just to answer a lower bound.
        count = 0
        for _ in await self.keys():
            count += 1
            if count > threshold:
                break
        return count

    # ---- writes (async; the broker applies the same gating) ---------- #
    async def write(self, *args, **kwargs):
        # `write(data)` or `write(data, slice=...)`; the payload is the first arg.
        data, rest = args[0], args[1:]
        return await self._run("write", *rest, payload=data, **kwargs)

    async def write_block(self, *args, **kwargs):
        # The data adapter protocol is `write_block(data, block, slice=...)`. The
        # broker splits the live value off as the payload and forwards the rest
        # (`block` and any `slice` keyword) through the ticket.
        data, rest = args[0], args[1:]
        return await self._run("write_block", *rest, payload=data, **kwargs)

    async def write_partition(self, *args, **kwargs):
        # The adapter protocol is `write_partition(partition, data)`.
        partition, data, rest = args[0], args[1], args[2:]
        return await self._run(
            "write_partition", partition, *rest, payload=data, **kwargs
        )

    async def append_partition(self, *args, **kwargs):
        partition, data, rest = args[0], args[1], args[2:]
        return await self._run(
            "append_partition", partition, *rest, payload=data, **kwargs
        )

    async def patch(self, *args, **kwargs):
        data, rest = args[0], args[1:]
        return await self._run("patch", *rest, payload=data, **kwargs)

    # ---- asset downloads (async; the broker gates them like a read) -- #
    async def read_asset(self, asset, relative_path=None) -> bytes:
        """Bytes of an ``Asset`` (or a file inside a directory asset).

        ``asset`` is a :class:`~tiled.server.schemas.Asset`; only its
        ``data_uri``/``is_directory`` cross the wire, so the worker re-resolves
        it under the target uid rather than trusting a client-supplied path.
        """
        import json

        # JSON-encode the descriptor: ticket args are a flat, JSON-safe sequence.
        descriptor = json.dumps(
            {"data_uri": asset.data_uri, "is_directory": asset.is_directory}
        )
        return await self._run(
            "read_asset",
            descriptor,
            None if relative_path is None else str(relative_path),
        )

    async def __getitem__(self, key):
        # A table selects columns with ``read(fields=...)``.
        return await self.get(key)


def _adapter_from_inline(descriptor):
    """Rebuild a self-contained child descriptor as a real in-process adapter.

    The worker inlines a child that has no file of its own (a ``MapAdapter``
    derived from a parsed file, or one of its children). Every structure family
    is reconstructed with its matching adapter class: containers recurse, and
    data leaves decode through the shared wire codec (or COO for sparse). There
    is no storage access here, so no broker is involved.
    """
    import base64

    from ..adapters.array import ArrayAdapter
    from ..adapters.mapping import MapAdapter
    from ..adapters.table import TableAdapter
    from ..structures.core import STRUCTURE_TYPES, Spec, StructureFamily

    family = StructureFamily(descriptor["structure_family"])
    structure = descriptor.get("structure")
    if structure is not None and isinstance(structure, dict):
        structure = STRUCTURE_TYPES[family].from_json(structure)
    metadata = descriptor.get("metadata") or {}
    specs = [Spec.from_json(spec) for spec in descriptor.get("specs") or []]

    if family is StructureFamily.container:
        children = {
            key: _adapter_from_inline(child)
            for key, child in descriptor.get("children", {}).items()
        }
        return MapAdapter(children, metadata=metadata, specs=specs)

    if family is StructureFamily.sparse:
        import numpy
        import sparse

        coo = descriptor["coo"]
        array = sparse.COO(
            coords=numpy.asarray(coo["coords"]),
            data=numpy.asarray(coo["data"]),
            shape=tuple(coo["shape"]),
        )
        return ArrayAdapter.from_array(array, metadata=metadata, specs=specs)

    from .types import BodyKind
    from .user_subprocess_broker.wire import decode_value

    value = decode_value(
        BodyKind(descriptor["body_kind"]),
        descriptor.get("body_meta") or {},
        base64.b64decode(descriptor.get("body_b64") or ""),
    )
    if family is StructureFamily.array:
        return ArrayAdapter.from_array(value, metadata=metadata, specs=specs)
    if family is StructureFamily.table:
        return TableAdapter.from_pandas(value, metadata=metadata, specs=specs)
    if family is StructureFamily.ragged:
        from ..adapters.ragged import RaggedAdapter

        return RaggedAdapter.from_array(value, metadata=metadata, specs=specs)
    if family is StructureFamily.awkward:
        from ..adapters.awkward import AwkwardAdapter

        return AwkwardAdapter.from_array(value, metadata=metadata, specs=specs)
    raise TypeError(f"Cannot rebuild an inline {family} adapter")


#: Structure families `BrokeredAdapter` can stand in for. This is the proxy's
#: capability: it names a family only when the proxy implements that family's
#: surface. ``bytes`` is included because the proxy implements ``read_asset``,
#: which serves an opaque file's bytes through the broker (the only access a
#: bytes node has). Sparse and awkward are absent because the proxy does not yet
#: implement their surfaces.
_BROKERABLE_FAMILIES = frozenset(
    {
        StructureFamily.array,
        StructureFamily.table,
        StructureFamily.container,
        StructureFamily.bytes,
    }
)


def supports_brokering(data_source) -> bool:
    """Whether `BrokeredAdapter` can stand in for this data source.

    Two generic conditions:

    1. every asset is ``file://`` (v1 brokers local files only);
    2. the structure family is one whose adapter surface the proxy implements.

    Condition 2 is a property of the proxy, not of any particular format: any
    array, table, or container adapter -- built-in or custom -- is served by the
    same methods. It is not a per-format allow-list; a family is listed only once
    the proxy implements its adapter surface.
    """
    from urllib.parse import urlparse

    assets = getattr(data_source, "assets", None) or []
    if not assets:
        return False
    if not all(urlparse(asset.data_uri).scheme == "file" for asset in assets):
        return False
    try:
        family = StructureFamily(data_source.structure_family)
    except ValueError:
        return False
    return family in _BROKERABLE_FAMILIES


def wrap_if_brokered(
    broker,
    data_source,
    *,
    metadata=None,
    specs=None,
    has_standing_queries: bool = False,
    adapter_cls=None,
    adapter_parameters=None,
    allowed_roots=None,
    writable_roots=None,
) -> BrokeredAdapter | None:
    """Return a brokered proxy for ``data_source``, or ``None`` if not applicable.

    This is the *tree-adapter-agnostic* seam. A tree adapter -- the Tiled
    catalog or otherwise -- can call it with a ``tiled.server.schemas.DataSource``
    and optional node metadata and specs, then either get a
    :class:`BrokeredAdapter` to use in place of its normal adapter, or ``None``
    meaning "build the adapter in-process as usual".

    ``adapter_cls`` and ``adapter_parameters`` let the caller say *which*
    adapter class to build and *how*, exactly as it would in-process. This
    package converts an importable class to the reference used by the worker;
    local classes cannot cross the process boundary and are omitted. The catalog
    passes the class it resolved from its own registry (so custom mimetypes work
    in the worker) and the ``from_catalog`` kwargs it would have used.

    ``None`` is returned when:

    - no broker is configured (``broker`` is ``None``);
    - the data source is not file-backed (v1 brokers ``file://`` only).

    A file-backed source that cannot be handled by the configured broker is
    rejected rather than silently opened in-process as the server user.

    Nothing here depends on the catalog: this is a pure function of the
    ``DataSource`` descriptor and the broker.
    """
    if broker is None:
        return None
    from urllib.parse import urlparse

    assets = getattr(data_source, "assets", None) or []
    if not any(urlparse(asset.data_uri).scheme == "file" for asset in assets):
        return None
    if has_standing_queries:
        raise BrokerUnsupportedError(
            "Brokered access to file-backed data with standing queries is not supported"
        )
    if not supports_brokering(data_source):
        raise BrokerUnsupportedError(
            "This file-backed data source is not supported by the configured broker"
        )
    adapter_reference = None
    if adapter_cls is not None and "<locals>" not in adapter_cls.__qualname__:
        adapter_reference = f"{adapter_cls.__module__}:{adapter_cls.__qualname__}"
    return BrokeredAdapter(
        broker,
        data_source,
        metadata=metadata,
        specs=specs,
        adapter=adapter_reference,
        adapter_parameters=(adapter_parameters if adapter_reference else None),
        allowed_roots=allowed_roots,
        writable_roots=writable_roots,
    )
