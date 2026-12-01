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
from ._brokers import AbstractBroker
from .policy import current_target_credentials
from .types import ReadTicket


def structure_to_json(structure) -> dict[str, Any] | None:
    "JSON form of a structure, matching what ``Structure.from_json`` consumes."
    if structure is None:
        return None
    if isinstance(structure, dict):
        return structure
    # `ArrayStructure` and friends serialize through pydantic-compatible
    # dataclass dumping; use the same shape the server stores in the catalog.
    import dataclasses

    if dataclasses.is_dataclass(structure):
        return dataclasses.asdict(structure)
    raise TypeError(f"Cannot serialize structure of type {type(structure).__name__}")


def _assets_of(data_source) -> list[str]:
    return [asset.data_uri for asset in data_source.assets]


def _asset_parameters_of(data_source) -> list[str]:
    return [
        getattr(asset, "parameter", None) or "data_uri" for asset in data_source.assets
    ]


def _asset_is_file_uri(data_source) -> bool:
    from urllib.parse import urlparse

    assets = getattr(data_source, "assets", None) or []
    if not assets:
        return False
    return all(urlparse(asset.data_uri).scheme == "file" for asset in assets)


class BrokeredAdapter:
    """Proxy a file-backed data source's reads through an :class:`AbstractBroker`."""

    def __init__(
        self,
        broker: AbstractBroker,
        data_source,
        *,
        metadata=None,
        specs=None,
    ):
        self._broker = broker
        self._data_source = data_source
        self._metadata = metadata if metadata is not None else {}
        self._specs = specs or []
        self.structure_family = data_source.structure_family
        self.structure_family_name = StructureFamily(data_source.structure_family)

    # ---- descriptor-only, no I/O ------------------------------------ #
    def structure(self):
        return self._data_source.structure

    def specs(self):
        return self._specs

    def metadata(self):
        return self._metadata

    @property
    def dims(self):
        structure = self.structure()
        return getattr(structure, "dims", None)

    # ---- ticket construction ---------------------------------------- #
    def _make_ticket(
        self, op: str, *args, body=None, body_kind=None, body_meta=None, **kwargs
    ) -> ReadTicket:
        specs = [
            {"name": s.name, "version": s.version}
            for s in (self._specs or [])
            if getattr(s, "name", None) is not None
        ]
        return ReadTicket(
            mimetype=self._data_source.mimetype,
            structure_family=self.structure_family_name,
            structure=structure_to_json(self._data_source.structure),
            parameters=dict(self._data_source.parameters or {}),
            properties=dict(self._data_source.properties or {}),
            assets=_assets_of(self._data_source),
            asset_parameters=_asset_parameters_of(self._data_source),
            metadata=self._metadata,
            specs=specs,
            op=op,
            args=tuple(args),
            kwargs=kwargs,
            body_kind=body_kind,
            body_meta=body_meta or {},
            body=body or b"",
        )

    async def _run(self, op: str, *args, payload: Any = None, **kwargs) -> Any:
        ticket = self._make_ticket(op, *args, **kwargs)
        credentials = current_target_credentials.get()
        return await self._broker.execute(ticket, credentials, payload)

    async def _write(self, op: str, data, *args, **kwargs) -> Any:
        # The broker decides how (or whether) to encode the payload; the
        # adapter only names the operation and passes the value through.
        return await self._run(op, *args, payload=data, **kwargs)

    # ---- reads (async, like the catalog wrappers) -------------------- #
    async def read(self, *args, **kwargs):
        return await self._run("read", *args, **kwargs)

    async def read_block(self, *args, **kwargs):
        return await self._run("read_block", *args, **kwargs)

    async def read_partition(self, *args, **kwargs):
        return await self._run("read_partition", *args, **kwargs)

    async def get(self, *args, **kwargs):  # table `.get()`
        return await self._run("read", *args, **kwargs)

    # ---- writes (async, same elevation and permission checks) ------- #
    async def write(self, *args, **kwargs):
        # `write(data)` or `write(data, slice=...)`; the payload is the first arg.
        data, rest = args[0], args[1:]
        return await self._write("write", data, *rest, **kwargs)

    async def write_block(self, *args, **kwargs):
        data, rest = args[0], args[1:]
        return await self._write("write_block", data, *rest, **kwargs)

    async def write_partition(self, *args, **kwargs):
        # The adapter protocol is `write_partition(partition, data)`.
        partition, data, rest = args[0], args[1], args[2:]
        return await self._write("write_partition", data, partition, *rest, **kwargs)

    async def patch(self, *args, **kwargs):
        data, rest = args[0], args[1:]
        return await self._write("patch", data, *rest, **kwargs)

    def __getitem__(self, key):
        # Column-style access is expected to be synchronous; it is not used for
        # storage reads in the catalog path (table reads select fields instead).
        raise TypeError(
            "BrokeredAdapter does not support synchronous __getitem__; "
            "read the table with fields=..."
        )


def supports_brokering(data_source) -> bool:
    "Whether this data source's reads can run in a worker (v1: file:// only)."
    return _asset_is_file_uri(data_source)


def wrap_if_brokered(
    broker,
    data_source,
    *,
    metadata=None,
    specs=None,
    has_standing_queries: bool = False,
) -> BrokeredAdapter | None:
    """Return a brokered proxy for ``data_source``, or ``None`` if not applicable.

    This is the *tree-adapter-agnostic* seam. Any tree adapter -- the Tiled
    catalog or otherwise -- can call it with the pieces it already has (a
    ``DataSource``-like object exposing ``mimetype``, ``structure_family``,
    ``assets``, ``parameters``, ``properties``, ``structure``; optional node
    metadata and specs) and either get a :class:`BrokeredAdapter` to use in
    place of its normal adapter, or ``None`` meaning "build the adapter
    in-process as usual".

    ``None`` is returned when:

    - no broker is configured (``broker`` is ``None``);
    - the data source is not file-backed (v1 brokers ``file://`` only);
    - the caller has standing queries that need a fully-built adapter to
      ``search`` (a proxy cannot search remote storage).

    Nothing here depends on the catalog: this is a pure function of the
    ``DataSource`` descriptor and the broker.
    """
    if broker is None:
        return None
    if has_standing_queries:
        return None
    if not supports_brokering(data_source):
        return None
    return BrokeredAdapter(broker, data_source, metadata=metadata, specs=specs)
