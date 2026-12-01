"""The ticket/envelope wire format: encode a reply, encode a write payload.

These helpers belong to *this* implementation, not to the broker interface.
A different broker may use a different transport (or none at all); the only
thing they share is :class:`~tiled.broker._brokers.AbstractBroker`.
"""

from __future__ import annotations

import io
from typing import Any

from ...adapters.utils import IncompatibleShapeError
from .._brokers import BrokerError
from ..types import BodyKind, DataEnvelope, ErrorCode


def decode_envelope(envelope: DataEnvelope) -> Any:
    "Materialize the value carried by ``envelope``, or raise its error."
    if not envelope.ok:
        raise_for_error(envelope)
    kind = envelope.body_kind
    if kind == BodyKind.none:
        return None
    if kind == BodyKind.json:
        return envelope.meta.get("value")
    if kind == BodyKind.ndarray:
        import numpy

        dtype = numpy.dtype(envelope.meta["dtype"])
        shape = tuple(envelope.meta["shape"])
        arr = numpy.frombuffer(envelope.body, dtype=dtype)
        if len(shape) == 0:
            return arr[0]
        return arr.reshape(shape)
    if kind == BodyKind.arrow:
        import pyarrow

        table = pyarrow.ipc.open_file(io.BytesIO(envelope.body)).read_all()
        return table.to_pandas()
    if kind == BodyKind.ragged:
        import awkward
        import pyarrow

        from ..structures.ragged import RaggedStructure, make_ragged_array

        structure = RaggedStructure.from_json(envelope.meta["structure"])
        table = pyarrow.ipc.open_file(io.BytesIO(envelope.body)).read_all()
        container = {
            key: column.to_pylist()[0]
            for key, column in zip(table.column_names, table.columns)
        }
        array = awkward.from_buffers(
            envelope.meta["awkward_form"], structure.shape[0], container
        )
        return make_ragged_array(array, shape=structure.shape)
    raise BrokerError(f"Unknown envelope body_kind {kind!r}")


def raise_for_error(envelope: DataEnvelope) -> None:
    "Raise the server-facing exception named by ``envelope``'s error code."
    code = envelope.error_code
    message = envelope.error_message or str(code)
    if code == ErrorCode.PermissionDenied:
        raise PermissionError(message)
    if code == ErrorCode.NotFound:
        raise FileNotFoundError(message)
    if code == ErrorCode.IndexOutOfBounds:
        raise IndexError(message)
    if code == ErrorCode.ShapeMismatch:
        raise IncompatibleShapeError(message)
    if code == ErrorCode.Unsupported:
        raise BrokerError(message)
    if code == ErrorCode.BadTicket:
        raise BrokerError(f"Bad ticket: {message}")
    raise BrokerError(message)


def encode_write_body(value) -> tuple[BodyKind, dict[str, Any], bytes]:
    """Encode a write payload as ``(body_kind, body_meta, body_bytes)``.

    Mirrors the worker's decoder: numpy arrays go as raw bytes, tables as
    Arrow IPC, and ragged arrays as Arrow IPC buffers plus an Awkward form.
    """
    import numpy
    import pandas
    import pyarrow

    if type(value).__name__ == "RaggedArray" or _looks_ragged(value):
        import awkward

        from ..structures.ragged import RaggedStructure, make_ragged_array

        value = make_ragged_array(value)
        form, _, buffers = awkward.to_buffers(value._impl)
        buffers = {key: numpy.asarray(val).ravel() for key, val in buffers.items()}
        structure = RaggedStructure.from_array(value)
        table = pyarrow.table({k: [v] for k, v in buffers.items()})
        sink = io.BytesIO()
        with pyarrow.ipc.new_file(sink, table.schema) as writer:
            writer.write_table(table)
        meta = {"structure": structure.to_json(), "awkward_form": form.to_dict()}
        return BodyKind.ragged, meta, sink.getvalue()
    if isinstance(value, numpy.ndarray):
        arr = numpy.ascontiguousarray(numpy.asarray(value))
        return (
            BodyKind.ndarray,
            {"dtype": arr.dtype.str, "shape": list(arr.shape)},
            arr.tobytes(),
        )
    if isinstance(value, pandas.DataFrame):
        table = pyarrow.Table.from_pandas(value, preserve_index=False)
        sink = io.BytesIO()
        with pyarrow.ipc.new_file(sink, table.schema) as writer:
            writer.write_table(table)
        return BodyKind.arrow, {}, sink.getvalue()
    if isinstance(value, pyarrow.Table):
        sink = io.BytesIO()
        with pyarrow.ipc.new_file(sink, value.schema) as writer:
            writer.write_table(value)
        return BodyKind.arrow, {}, sink.getvalue()
    todense = getattr(value, "todense", None)
    if callable(todense):
        return encode_write_body(todense())
    raise TypeError(f"Cannot encode write payload of type {type(value).__name__}")


def _looks_ragged(value) -> bool:
    # Avoid importing awkward/ragged just to check; the class name is stable.
    return type(value).__module__.startswith(("ragged", "awkward"))
