"""The ticket and envelope types a broker exchanges with its executor.

Everything here must be JSON-serializable (plus a raw binary body), because an
implementation may carry it across a process boundary. In particular we never
use ``pickle``: a ticket is untrusted input to whatever executes it, and a
pickle would make that input executable.

Framing
-------
A message (ticket in, envelope out) is::

    <header as compact JSON bytes>\\n<raw body bytes>

The header is the first line up to the first ``\\n``; the rest of the stream is
the body. The header field ``body_length`` gives the number of body bytes.
Nothing about the body is interpreted from the header unless the header says
``ok`` and names a known ``body_kind``.
"""

from __future__ import annotations

import builtins
import dataclasses
import enum
import json
from dataclasses import dataclass, field
from typing import Any

from ..ndslice import NDBlock, NDSlice


class Op(enum.StrEnum):
    """Which storage-touching operation the worker should perform."""

    read = "read"
    read_block = "read_block"
    read_partition = "read_partition"
    # A single named item (`adapter.get(key)`): column values for tables and
    # sparse arrays, a child *descriptor* for containers.
    get = "get"
    # A container's child names (`adapter.keys()`).
    keys = "keys"
    # Raw bytes of one asset (`adapter.asset_by_id(id)`), optionally a file
    # inside a directory asset addressed by ``relative_path``.
    read_asset = "read_asset"
    # Write operations. They go to the broker exactly as reads do, so whatever
    # gate the implementation applies to reading applies to writing too.
    write = "write"
    write_block = "write_block"
    write_partition = "write_partition"
    append_partition = "append_partition"
    patch = "patch"


#: Ops that modify storage. All other ops are reads.
_WRITE_OPS = frozenset(
    {
        Op.write,
        Op.write_block,
        Op.write_partition,
        Op.append_partition,
        Op.patch,
    }
)


class BodyKind(enum.StrEnum):
    """How the envelope body is encoded."""

    ndarray = "ndarray"  # raw C-contiguous bytes; header carries dtype/shape
    arrow = "arrow"  # Arrow IPC file bytes
    ragged = "ragged"  # Arrow IPC file bytes; the header carries a RaggedStructure
    json = "json"  # no body; the value is in the header
    bytes = "bytes"  # opaque raw bytes (e.g. a downloadable asset)
    none = "none"  # no body, no value (e.g. container structure())


class ErrorCode(enum.StrEnum):
    """Stable error classes the broker maps back onto the server's exceptions."""

    PermissionDenied = "PermissionDenied"  # EACCES -> 403
    NotFound = "NotFound"  # ENOENT -> 404
    ShapeMismatch = "ShapeMismatch"  # 422
    IndexOutOfBounds = "IndexOutOfBounds"  # IndexError -> 500/416
    Unsupported = "Unsupported"  # 400/405
    BadTicket = "BadTicket"  # malformed input from the server
    Internal = "Internal"  # anything else -> 500


def _encode_slice_arg(arg: Any) -> Any:
    "Encode one positional argument of a read call as JSON."
    if arg is Ellipsis:
        return {"__ellipsis__": True}
    if isinstance(arg, builtins.slice):
        return {
            "__slice__": True,
            "start": arg.start,
            "stop": arg.stop,
            "step": arg.step,
        }
    if arg is None or isinstance(arg, (bool, int, str)):
        # ``None`` is a real argument value (e.g. a container child lookup with
        # ``fields=None``), not an error: pass it through as JSON null. Booleans
        # (an asset's ``is_directory``) likewise.
        return arg
    raise TypeError(f"Cannot encode read argument {arg!r}")


def _decode_slice_arg(arg: Any) -> Any:
    if isinstance(arg, dict):
        if arg.get("__ellipsis__"):
            return Ellipsis
        if arg.get("__slice__"):
            return builtins.slice(arg.get("start"), arg.get("stop"), arg.get("step"))
    return arg


def _encode_ndslice(slice: NDSlice | NDBlock) -> list[Any]:
    """Encode an NDSlice or NDBlock as JSON, preserving integer (block) indices."""
    return [
        _encode_slice_arg(arg)
        if arg is Ellipsis or isinstance(arg, builtins.slice)
        else _encode_slice_arg(int(arg))
        for arg in slice
    ]


def _decode_ndslice(payload: list[Any], cls=NDSlice) -> NDSlice:
    return cls(*(_decode_slice_arg(a) for a in payload))


@dataclass(frozen=True)
class Ticket:
    """A self-contained description of one operation to perform in a worker.

    It describes reads *and* writes: the worker builds an adapter purely from
    the serialized data source, and the envelope it returns is self-describing.
    Write payloads are carried in ``body`` (see :class:`BodyKind`).

    ``adapter`` names the adapter class to build, as ``module:QualName``. The
    server resolves it from *its* registry -- which includes any custom adapters
    it was configured with -- and the worker imports the same class, so both
    sides agree for built-in and custom formats alike. ``adapter_parameters``
    are the exact ``from_catalog`` keyword arguments the server would have used,
    so the worker's construction is byte-identical. ``None``/empty falls back to
    the worker's default mimetype map, for callers that do not supply them.

    ``data_source`` is ``tiled.structures.data_source.DataSource`` in its JSON
    form -- the same shape :meth:`DataSource.from_json` consumes. Carrying it
    whole (rather than re-deriving ``mimetype``/``structure``/assets) lets the
    worker reuse Tiled's own ``from_json`` and
    :func:`~tiled.adapters.utils.init_adapter_from_catalog`.
    """

    #: `tiled.structures.data_source.DataSource` as JSON.
    data_source: dict[str, Any]
    #: Adapter class to build, as ``module:QualName`` (see the class docstring).
    adapter: str | None = None
    #: Exact ``from_catalog`` keyword arguments for ``adapter``.
    adapter_parameters: dict[str, Any] = field(default_factory=dict)
    #: Configured readable file roots for adapter and asset access.
    allowed_roots: tuple[str, ...] = ()
    #: Configured writable file roots; the worker grants mutation rights only here.
    writable_roots: tuple[str, ...] = ()
    #: Node metadata/specs, so the worker can build the adapter without the DB.
    metadata: dict[str, Any] | None = None
    specs: list[dict[str, Any]] = field(default_factory=list)
    op: Op = Op.read
    #: Positional args for the op (for ``read``/``read_block`` these are a
    #: slice/block; for table reads a fields list; for partition an int).
    args: tuple[Any, ...] = ()
    #: Keyword args for the op, JSON-encoded (e.g. ``fields``, ``slice``).
    kwargs: dict[str, Any] = field(default_factory=dict)
    #: For write ops: how ``body`` is encoded. ``ndarray`` (header carries
    #: dtype/shape), ``arrow`` (a table), or ``ragged`` (Arrow IPC buffers plus
    #: a RaggedStructure in the header).
    body_kind: BodyKind | None = None
    #: For write ops: metadata describing ``body`` (dtype/shape or structure).
    body_meta: dict[str, Any] = field(default_factory=dict)
    #: For write ops: the raw payload bytes, sent as the message body.
    body: bytes = b""

    @property
    def is_write(self) -> bool:
        return self.op in _WRITE_OPS

    def specs_list(self):
        "Materialize ``specs`` as :class:`~tiled.structures.core.Spec` objects."
        from ..structures.core import Spec

        return [Spec.from_json(spec) for spec in self.specs]

    def to_json(self) -> dict[str, Any]:
        return {
            "data_source": self.data_source,
            "adapter": self.adapter,
            "adapter_parameters": self.adapter_parameters,
            "allowed_roots": list(self.allowed_roots),
            "writable_roots": list(self.writable_roots),
            "metadata": self.metadata,
            "specs": self.specs,
            "op": str(self.op),
            "args": [_encode_ticket_arg(a) for a in self.args],
            "kwargs": {k: _encode_ticket_arg(v) for k, v in self.kwargs.items()},
            "body_kind": str(self.body_kind) if self.body_kind else None,
            "body_meta": self.body_meta,
        }

    @classmethod
    def from_json(cls, payload: dict[str, Any], body: bytes = b"") -> Ticket:
        return cls(
            data_source=payload["data_source"],
            adapter=payload.get("adapter"),
            adapter_parameters=payload.get("adapter_parameters") or {},
            allowed_roots=tuple(payload.get("allowed_roots") or ()),
            writable_roots=tuple(payload.get("writable_roots") or ()),
            metadata=payload.get("metadata"),
            specs=list(payload.get("specs") or []),
            op=Op(payload.get("op", "read")),
            args=tuple(_decode_ticket_arg(a) for a in payload.get("args") or ()),
            kwargs={
                k: _decode_ticket_arg(v)
                for k, v in (payload.get("kwargs") or {}).items()
            },
            body_kind=(
                BodyKind(payload["body_kind"]) if payload.get("body_kind") else None
            ),
            body_meta=payload.get("body_meta") or {},
            body=body,
        )


def _encode_ticket_arg(arg: Any) -> Any:
    if isinstance(arg, NDSlice):  # NDBlock is an NDSlice subclass
        return {"__ndslice__": _encode_ndslice(arg), "block": isinstance(arg, NDBlock)}
    if isinstance(arg, (list, tuple)):
        return {"__list__": [_encode_ticket_arg(a) for a in arg]}
    return _encode_slice_arg(arg)


def _decode_ticket_arg(arg: Any) -> Any:
    if isinstance(arg, dict):
        if "__ndslice__" in arg:
            cls = NDBlock if arg.get("block") else NDSlice
            return _decode_ndslice(arg["__ndslice__"], cls)
        if "__list__" in arg:
            return [_decode_ticket_arg(a) for a in arg["__list__"]]
    return _decode_slice_arg(arg)


@dataclass(frozen=True)
class DataEnvelope:
    """The worker's response: either a value or an error.

    Layout on the wire: one JSON header line, then (if ``body_kind`` is
    ``ndarray`` or ``arrow``) the raw body.
    """

    ok: bool = True
    body_kind: BodyKind = BodyKind.none
    #: For ``json``: the JSON value. For ``ndarray``: ``{"dtype", "shape"}``.
    meta: dict[str, Any] = field(default_factory=dict)
    body: bytes = b""
    #: For errors.
    error_code: ErrorCode | None = None
    error_message: str | None = None

    def to_json(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "body_kind": str(self.body_kind),
            "meta": self.meta,
            "error_code": str(self.error_code) if self.error_code else None,
            "error_message": self.error_message,
        }

    @classmethod
    def from_json(cls, payload: dict[str, Any], body: bytes = b"") -> DataEnvelope:
        code = payload.get("error_code")
        return cls(
            ok=bool(payload.get("ok", False)),
            body_kind=BodyKind(payload.get("body_kind", "none")),
            meta=payload.get("meta") or {},
            body=body,
            error_code=ErrorCode(code) if code else None,
            error_message=payload.get("error_message"),
        )


def structure_to_json(structure) -> dict[str, Any] | list[Any] | None:
    "JSON form of a structure, matching what ``Structure.from_json`` consumes."
    if structure is None:
        return None
    if isinstance(structure, dict):
        return structure
    if isinstance(structure, (tuple, list)):
        return [list(structure[0]), list(structure[1])]
    if dataclasses.is_dataclass(structure):
        return dataclasses.asdict(structure)
    raise TypeError(f"Cannot serialize structure of type {type(structure).__name__}")


def encode_message(header: dict[str, Any], body: bytes = b"") -> bytes:
    "Serialize a header + optional binary body into the framing above."
    header = dict(header)
    header["body_length"] = len(body)
    return json.dumps(header, separators=(",", ":")).encode() + b"\n" + body


def decode_message(raw: bytes) -> tuple[dict[str, Any], bytes]:
    "Inverse of :func:`encode_message`."
    newline, _, rest = raw.partition(b"\n")
    if not _:
        raise ValueError("Malformed message: no header/body separator")
    header = json.loads(newline)
    body_length = int(header.get("body_length", 0))
    body = rest[:body_length]
    if len(body) != body_length:
        raise ValueError(
            f"Malformed message: expected {body_length} body bytes, got {len(body)}"
        )
    return header, body
