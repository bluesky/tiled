"""The elevated worker: the only code that runs with the target uid.

This is a *leaf* program. It is started (usually via ``sudo``) as the target
user, reads exactly one :class:`~tiled.broker.types.ReadTicket` from stdin,
performs the requested operation, and writes one
:class:`~tiled.broker.types.DataEnvelope` to stdout.

Security properties this file is responsible for:

- It never executes or imports anything named by the ticket. The adapter class
  is chosen from a fixed ``mimetype -> class`` map (the server's registry), and
  assets are filtered to a fixed set of allowed URI schemes (``file`` for v1).
- It only knows the stdin/stdout framing in :mod:`tiled.broker.types`; no
  pickles, no shell.
- It reports errors as structured codes instead of leaking tracebacks.

It is deliberately import-light: it must not touch the server's database, auth,
or storage pools.
"""

from __future__ import annotations

import errno
import io
import os
import resource
import sys

from ...utils import path_from_uri
from ..types import (
    BodyKind,
    DataEnvelope,
    ErrorCode,
    Op,
    ReadTicket,
    encode_message,
)

#: Asset URI schemes the worker is allowed to open.
_ALLOWED_SCHEMES = frozenset({"file"})

#: Resource limits applied before doing any I/O (best-effort).
_RLIMITS = {
    "RLIMIT_NOFILE": 256,
    "RLIMIT_CPU": 60,
    "RLIMIT_FSIZE": 8 * 1024**3,
}


class WorkerError(Exception):
    def __init__(self, code: ErrorCode, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def _apply_rlimits() -> None:
    for name, soft_limit in _RLIMITS.items():
        limit = getattr(resource, name, None)
        if limit is None:
            continue
        try:
            current = resource.getrlimit(limit)
            hard = current[1]
            if current[0] != resource.RLIM_INFINITY:
                soft_limit = min(soft_limit, current[0])
            if hard != resource.RLIM_INFINITY:
                hard = max(hard, soft_limit)
            resource.setrlimit(limit, (soft_limit, hard))
        except (ValueError, OSError):
            pass


# --------------------------------------------------------------------------- #
# Building an adapter from a ticket -- fixed map, no dynamic imports of names.
# --------------------------------------------------------------------------- #


def _adapter_class_for(mimetype: str | None):
    if not mimetype:
        raise WorkerError(ErrorCode.Unsupported, "Ticket has no mimetype")
    from ...mimetypes import DEFAULT_ADAPTERS_BY_MIMETYPE

    try:
        adapter_cls = DEFAULT_ADAPTERS_BY_MIMETYPE[mimetype]
    except KeyError:
        raise WorkerError(
            ErrorCode.Unsupported, f"No registered adapter for mimetype {mimetype!r}"
        )
    return adapter_cls


def _placeholder_node(ticket: ReadTicket):
    "A minimal stand-in for an ORM Node (only what from_catalog reads)."

    class _Node:
        structure_family = ticket.structure_family
        metadata_ = ticket.metadata if ticket.metadata is not None else {}
        specs = ticket.specs_list()

    return _Node()


def _data_source(ticket: ReadTicket):
    "Rebuild a server ``DataSource`` from the ticket (structure, parameters, assets)."
    from ...server.schemas import Asset, DataSource
    from ...structures.core import STRUCTURE_TYPES

    structure = None
    if ticket.structure is not None:
        structure_cls = STRUCTURE_TYPES[ticket.structure_family]
        structure = structure_cls.from_json(ticket.structure)
    assets = [Asset(data_uri=uri, is_directory=False) for uri in ticket.assets]
    # Asset `parameter`/`num` tell `init_adapter_from_catalog` whether the adapter
    # takes one `data_uri` or a list of `data_uris`, and under which name. The
    # server passes the real parameter through; the `data_uris` default covers
    # adapters (e.g. CSV) that always take a list.
    parameters = ticket.asset_parameters or []
    if len(assets) == 1:
        assets[0].parameter = parameters[0] if parameters else "data_uri"
        if assets[0].parameter == "data_uris":
            assets[0].num = 0
    else:
        for num, asset in enumerate(assets):
            asset.parameter = (
                parameters[num] if num < len(parameters) else None
            ) or "data_uris"
            asset.num = num
    return DataSource(
        structure_family=ticket.structure_family,
        structure=structure,
        mimetype=ticket.mimetype,
        parameters=dict(ticket.parameters or {}),
        properties=dict(ticket.properties or {}),
        assets=assets,
    )


def _check_assets(assets: list[str]) -> None:
    from urllib.parse import urlparse

    for uri in assets:
        scheme = urlparse(uri).scheme
        if scheme not in _ALLOWED_SCHEMES:
            raise WorkerError(
                ErrorCode.Unsupported,
                f"Asset scheme {scheme!r} is not served by the worker",
            )


def _build_adapter(ticket: ReadTicket):
    _check_assets(ticket.assets)
    adapter_cls = _adapter_class_for(ticket.mimetype)
    data_source = _data_source(ticket)

    params = dict(ticket.parameters or {})
    if getattr(adapter_cls, "accepts_readable_directories", False):
        params["readable_directories"] = _readable_directories(ticket.assets)
    node = _placeholder_node(ticket)
    # Mirror `CatalogNodeAdapter.get_adapter`: call the adapter's own
    # `from_catalog`, which handles format-specific construction (e.g. HDF5
    # opening a tree, Zarr, CSV sequences, ...).
    return adapter_cls.from_catalog(data_source, node, **params)


def _readable_directories(assets: list[str]) -> list[str]:
    """Directories the worker treats as safe parents of referenced files.

    A ticket's assets are already restricted to ``file://`` and come from the
    catalog's validated data sources, so each asset's own directory is used; an
    adapter following a reference to another file is then confined to it.
    """
    return sorted({str(path_from_uri(uri).parent) for uri in assets})


# --------------------------------------------------------------------------- #
# Encoding results.
# --------------------------------------------------------------------------- #


def _ndarray_envelope(result) -> DataEnvelope:
    import numpy

    arr = numpy.ascontiguousarray(numpy.asarray(result))
    return DataEnvelope(
        ok=True,
        body_kind=BodyKind.ndarray,
        meta={"dtype": arr.dtype.str, "shape": list(arr.shape)},
        body=arr.tobytes(),
    )


def _arrow_envelope(table) -> DataEnvelope:
    import pyarrow

    sink = io.BytesIO()
    with pyarrow.ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    return DataEnvelope(
        ok=True,
        body_kind=BodyKind.arrow,
        meta={"columns": list(table.column_names)},
        body=sink.getvalue(),
    )


def _json_envelope(value) -> DataEnvelope:
    return DataEnvelope(ok=True, body_kind=BodyKind.json, meta={"value": value})


def _structure_to_json(structure):
    "JSON form of a structure, or ``(shape, chunks)`` if that is what was given."
    import dataclasses

    if isinstance(structure, (tuple, list)):
        # Already ``(shape, chunks)`` as a JSON-friendly pair.
        return [list(structure[0]), list(structure[1])]
    if dataclasses.is_dataclass(structure):
        dumped = dataclasses.asdict(structure)
        # `data_type`/`chunks` may hold tuples; asdict keeps them as-is, and the
        # codec is JSON, so coerce the known tuple-valued fields.
        for key in ("shape", "chunks", "dims"):
            if isinstance(dumped.get(key), tuple):
                dumped[key] = list(dumped[key])
        return dumped
    return structure


def _looks_ragged(value) -> bool:
    "Whether ``value`` is a ragged/awkward array (without importing either)."
    return type(value).__module__.split(".")[0] in {"ragged", "awkward"}


def _encode_result(result) -> DataEnvelope:
    import numpy
    import pandas
    import pyarrow

    if isinstance(result, numpy.ndarray):
        return _ndarray_envelope(result)
    if isinstance(result, pandas.DataFrame):
        return _arrow_envelope(pyarrow.Table.from_pandas(result, preserve_index=False))
    if isinstance(result, pyarrow.Table):
        return _arrow_envelope(result)
    # Ragged arrays cross as Arrow IPC buffers plus an Awkward form.
    if _looks_ragged(result):
        import awkward
        import numpy
        import pyarrow

        array = result
        form, _, buffers = awkward.to_buffers(array._impl)
        buffers = {key: numpy.asarray(val).ravel() for key, val in buffers.items()}
        table = pyarrow.table({k: [v] for k, v in buffers.items()})
        sink = io.BytesIO()
        with pyarrow.ipc.new_file(sink, table.schema) as writer:
            writer.write_table(table)
        from ...structures.ragged import RaggedStructure

        return DataEnvelope(
            ok=True,
            body_kind=BodyKind.ragged,
            meta={
                "structure": RaggedStructure.from_array(array).to_json(),
                "awkward_form": form.to_dict(),
            },
            body=sink.getvalue(),
        )
    # Sparse arrays: densify for the wire.
    todense = getattr(result, "todense", None)
    if callable(todense):
        return _ndarray_envelope(todense())
    raise WorkerError(
        ErrorCode.Internal, f"Cannot encode result of type {type(result).__name__}"
    )


# --------------------------------------------------------------------------- #
# Performing an operation.
# --------------------------------------------------------------------------- #


def _decode_body(ticket: ReadTicket):
    """Reconstruct the write payload (ndarray, table, or ragged array)."""
    kind = ticket.body_kind
    if kind is None:
        raise WorkerError(ErrorCode.BadTicket, "write op without a body_kind")
    if kind == BodyKind.ndarray:
        import numpy

        dtype = numpy.dtype(ticket.body_meta["dtype"])
        shape = tuple(ticket.body_meta["shape"])
        return numpy.frombuffer(ticket.body, dtype=dtype).reshape(shape)
    if kind == BodyKind.arrow:
        import pyarrow

        table = pyarrow.ipc.open_file(io.BytesIO(ticket.body)).read_all()
        return table.to_pandas()
    if kind == BodyKind.ragged:
        import awkward
        import pyarrow

        from ...structures.ragged import RaggedStructure, make_ragged_array

        structure = RaggedStructure.from_json(ticket.body_meta["structure"])
        table = pyarrow.ipc.open_file(io.BytesIO(ticket.body)).read_all()
        # Each form-key is a column holding exactly one buffer, mirroring the
        # `awkward.to_buffers` layout the server used to build the body.
        container = {
            key: column.to_pylist()[0]
            for key, column in zip(table.column_names, table.columns)
        }
        array = awkward.from_buffers(
            ticket.body_meta["awkward_form"], structure.shape[0], container
        )
        return make_ragged_array(array, shape=structure.shape)
    raise WorkerError(ErrorCode.BadTicket, f"Unsupported body_kind {kind!r}")


def _perform(adapter, ticket: ReadTicket) -> DataEnvelope:
    op = ticket.op
    args = list(ticket.args)
    kwargs = dict(ticket.kwargs)
    if op == Op.metadata:
        return _json_envelope(adapter.metadata())
    if op == Op.specs:
        return _json_envelope(
            [{"name": s.name, "version": s.version} for s in adapter.specs()]
        )
    if op == Op.structure:
        return DataEnvelope(ok=True, body_kind=BodyKind.none)
    if op == Op.list_directory:
        # Operational diagnostic: enumerate a directory as the target uid.
        directory = path_from_uri(ticket.assets[0])
        entries = []
        for name in sorted(os.listdir(directory)):
            entry_path = directory / name
            st = os.stat(entry_path)
            entries.append(
                {
                    "name": name,
                    "size": st.st_size,
                    "mode": oct(st.st_mode & 0o777),
                    "is_dir": entry_path.is_dir(),
                }
            )
        return _json_envelope(entries)
    if op == Op.read:
        result = adapter.read(*args, **kwargs)
    elif op == Op.read_block:
        result = adapter.read_block(*args, **kwargs)
    elif op == Op.read_partition:
        result = adapter.read_partition(*args, **kwargs)
    elif op == Op.write:
        adapter.write(_decode_body(ticket))
        return DataEnvelope(ok=True, body_kind=BodyKind.none)
    elif op == Op.write_block:
        adapter.write_block(_decode_body(ticket), *args, **kwargs)
        return DataEnvelope(ok=True, body_kind=BodyKind.none)
    elif op == Op.write_partition:
        # Ticket args are `(partition,)`; the payload travels in the body.
        adapter.write_partition(args[0], _decode_body(ticket), **kwargs)
        return DataEnvelope(ok=True, body_kind=BodyKind.none)
    elif op == Op.patch:
        new_structure = adapter.patch(_decode_body(ticket), *args, **kwargs)
        # `patch` may resize the array; the new shape/chunks must travel back so
        # the catalog can update its record. `None` means "structure unchanged".
        if new_structure is None:
            return DataEnvelope(ok=True, body_kind=BodyKind.none)
        return _json_envelope(_structure_to_json(new_structure))
    elif op == Op.__getitem__:
        # A container column: return bytes for the child array read.
        raise WorkerError(
            ErrorCode.Unsupported, "Column selection goes via read(fields=...)"
        )
    else:
        raise WorkerError(ErrorCode.Unsupported, f"Unsupported op {op!r}")
    return _encode_result(result)


# --------------------------------------------------------------------------- #
# Error mapping and top-level handling.
# --------------------------------------------------------------------------- #


def _map_exception(exc: BaseException) -> WorkerError:
    if isinstance(exc, WorkerError):
        return exc
    if isinstance(exc, PermissionError):
        return WorkerError(ErrorCode.PermissionDenied, str(exc))
    if isinstance(exc, FileNotFoundError):
        return WorkerError(ErrorCode.NotFound, str(exc))
    if isinstance(exc, IndexError):
        return WorkerError(ErrorCode.IndexOutOfBounds, str(exc))
    err = getattr(exc, "errno", None)
    if err == errno.EACCES:
        return WorkerError(ErrorCode.PermissionDenied, str(exc))
    if err == errno.ENOENT:
        return WorkerError(ErrorCode.NotFound, str(exc))
    if isinstance(exc, ValueError) and "shape" in str(exc).lower():
        return WorkerError(ErrorCode.ShapeMismatch, str(exc))
    return WorkerError(ErrorCode.Internal, f"{type(exc).__name__}: {exc}")


def _encode_envelope(envelope: DataEnvelope) -> bytes:
    return encode_message(
        {
            "ok": envelope.ok,
            "body_kind": str(envelope.body_kind),
            "meta": envelope.meta,
        },
        envelope.body,
    )


def _encode_error(error: WorkerError) -> bytes:
    return encode_message(
        {
            "ok": False,
            "body_kind": str(BodyKind.none),
            "error_code": str(error.code),
            "error_message": error.message,
        }
    )


def handle(raw: bytes) -> bytes:
    "Process one raw request, returning one raw response."
    from ..types import decode_message

    try:
        header, body = decode_message(raw)
        ticket = ReadTicket.from_json(header, body)
    except Exception as exc:  # malformed input from the server
        return _encode_error(WorkerError(ErrorCode.BadTicket, str(exc)))
    try:
        _apply_rlimits()
        # `list_directory` needs no adapter; run it directly.
        if ticket.op == Op.list_directory:
            envelope = _perform(None, ticket)
        else:
            adapter = _build_adapter(ticket)
            envelope = _perform(adapter, ticket)
    except BaseException as exc:  # noqa: BLE001 - report everything as a code
        return _encode_error(_map_exception(exc))
    return _encode_envelope(envelope)


def main(argv: list[str] | None = None) -> int:
    payload = sys.stdin.buffer.read()
    sys.stdout.buffer.write(handle(payload))
    sys.stdout.buffer.flush()
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
