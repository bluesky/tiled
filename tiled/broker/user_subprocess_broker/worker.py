"""The elevated worker: the only code that runs with the target uid.

This is a *leaf* program. It is started (usually via ``sudo``) as the target
user, reads exactly one :class:`~tiled.broker.types.Ticket` from stdin,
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
import resource
import sys

from ...utils import path_from_uri
from ..types import (
    BodyKind,
    DataEnvelope,
    ErrorCode,
    Op,
    Ticket,
    encode_message,
    structure_to_json,
)
from .wire import decode_value, encode_value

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


def _placeholder_node(ticket: Ticket):
    "A minimal stand-in for an ORM Node (only what from_catalog reads)."

    class _Node:
        structure_family = ticket.structure_family
        metadata_ = ticket.metadata if ticket.metadata is not None else {}
        specs = ticket.specs_list()

    return _Node()


def _data_source(ticket: Ticket):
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


def _build_adapter(ticket: Ticket):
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


def _json_envelope(value) -> DataEnvelope:
    return DataEnvelope(ok=True, body_kind=BodyKind.json, meta={"value": value})


# --------------------------------------------------------------------------- #
# Performing an operation.
# --------------------------------------------------------------------------- #


def _perform(adapter, ticket: Ticket) -> DataEnvelope:
    op = ticket.op
    args = list(ticket.args)
    kwargs = dict(ticket.kwargs)
    if op in (Op.read, Op.read_block, Op.read_partition):
        result = getattr(adapter, op.value)(*args, **kwargs)
    elif op in (Op.write, Op.write_block, Op.write_partition):
        if ticket.body_kind is None:
            raise WorkerError(ErrorCode.BadTicket, "write op without a body_kind")
        data = decode_value(ticket.body_kind, ticket.body_meta, ticket.body)
        if op == Op.write_partition:
            getattr(adapter, op.value)(args[0], data, **kwargs)
        else:
            getattr(adapter, op.value)(data, *args, **kwargs)
        return DataEnvelope(ok=True, body_kind=BodyKind.none)
    elif op == Op.patch:
        if ticket.body_kind is None:
            raise WorkerError(ErrorCode.BadTicket, "write op without a body_kind")
        data = decode_value(ticket.body_kind, ticket.body_meta, ticket.body)
        new_structure = adapter.patch(data, *args, **kwargs)
        # `patch` may resize the array; the new shape/chunks must travel back so
        # the catalog can update its record. `None` means "structure unchanged".
        if new_structure is None:
            return DataEnvelope(ok=True, body_kind=BodyKind.none)
        return _json_envelope(structure_to_json(new_structure))
    else:
        raise WorkerError(ErrorCode.Unsupported, f"Unsupported op {op!r}")
    try:
        body_kind, meta, body = encode_value(result)
    except TypeError as exc:
        raise WorkerError(ErrorCode.Internal, str(exc)) from exc
    return DataEnvelope(ok=True, body_kind=body_kind, meta=meta, body=body)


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
    return encode_message(envelope.to_json(), envelope.body)


def _encode_error(error: WorkerError) -> bytes:
    return encode_message(
        DataEnvelope(
            ok=False,
            body_kind=BodyKind.none,
            error_code=error.code,
            error_message=error.message,
        ).to_json()
    )


def handle(raw: bytes) -> bytes:
    "Process one raw request, returning one raw response."
    from ..types import decode_message

    try:
        header, body = decode_message(raw)
        ticket = Ticket.from_json(header, body)
    except Exception as exc:  # malformed input from the server
        return _encode_error(WorkerError(ErrorCode.BadTicket, str(exc)))
    try:
        _apply_rlimits()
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
