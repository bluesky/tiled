"""The ticket/envelope wire format: encode and decode values for a worker.

These helpers belong to *this* implementation, not to the broker interface.
A different broker may use a different transport (or none at all); the only
thing they share is :class:`~tiled.broker._brokers.AbstractBroker`.
"""

from __future__ import annotations

import io
from typing import Any

from ...adapters.utils import IncompatibleShapeError
from .._brokers import BrokerError, BrokerNotFoundError, BrokerPermissionError
from ..types import BodyKind, DataEnvelope, ErrorCode


def decode_envelope(envelope: DataEnvelope) -> Any:
    "Materialize the value carried by ``envelope``, or raise its error."
    if not envelope.ok:
        raise_for_error(envelope)
    return decode_value(envelope.body_kind, envelope.meta, envelope.body)


def decode_value(kind: BodyKind, meta: dict[str, Any], body: bytes) -> Any:
    "Decode a value from its body kind, metadata, and raw bytes."
    if kind == BodyKind.none:
        return None
    if kind == BodyKind.json:
        return meta.get("value")
    if kind == BodyKind.bytes:
        return body
    if kind == BodyKind.ndarray:
        import numpy

        dtype = _numpy_dtype_from_metadata(numpy, meta["dtype"])
        shape = tuple(meta["shape"])
        return numpy.frombuffer(body, dtype=dtype).reshape(shape)
    if kind == BodyKind.arrow:
        import pyarrow

        table = pyarrow.ipc.open_file(io.BytesIO(body)).read_all()
        return table.to_pandas()
    if kind == BodyKind.ragged:
        import awkward
        import numpy
        import pyarrow

        from ...structures.ragged import RaggedStructure, make_ragged_array

        structure = RaggedStructure.from_json(meta["structure"])
        table = pyarrow.ipc.open_file(io.BytesIO(body)).read_all()
        form = awkward.forms.from_dict(meta["awkward_form"])
        buffer_dtypes = form.expected_from_buffers()
        container = {
            key: numpy.asarray(column.to_pylist()[0], dtype=buffer_dtypes[key])
            for key, column in zip(table.column_names, table.columns)
        }
        array = awkward.from_buffers(
            meta["awkward_form"], structure.shape[0], container
        )
        return make_ragged_array(array, shape=structure.shape)
    raise BrokerError(f"Unknown body_kind {kind!r}")


def raise_for_error(envelope: DataEnvelope) -> None:
    "Raise the server-facing exception named by ``envelope``'s error code."
    code = envelope.error_code
    message = envelope.error_message or str(code)
    if code == ErrorCode.PermissionDenied:
        raise BrokerPermissionError(message)
    if code == ErrorCode.NotFound:
        raise BrokerNotFoundError(message)
    if code == ErrorCode.IndexOutOfBounds:
        raise IndexError(message)
    if code == ErrorCode.ShapeMismatch:
        raise IncompatibleShapeError(message)
    if code == ErrorCode.BadTicket:
        raise BrokerError(f"Bad ticket: {message}")
    raise BrokerError(message)


def encode_value(value) -> tuple[BodyKind, dict[str, Any], bytes]:
    """Encode a value as ``(body_kind, metadata, body_bytes)``.

    Numpy arrays go as raw bytes, tables as Arrow IPC, and ragged arrays as
    Arrow IPC buffers plus an Awkward form.
    """
    import numpy
    import pandas
    import pyarrow

    if isinstance(value, (bytes, bytearray, memoryview)):
        return BodyKind.bytes, {}, bytes(value)
    if _is_ragged(value):
        import dataclasses

        import awkward

        from ...structures.ragged import RaggedStructure, make_ragged_array

        value = make_ragged_array(value)
        form, _, buffers = awkward.to_buffers(value._impl)
        buffers = {key: numpy.asarray(val).ravel() for key, val in buffers.items()}
        structure = RaggedStructure.from_array(value)
        table = pyarrow.table({k: [v] for k, v in buffers.items()})
        meta = {
            "structure": dataclasses.asdict(structure),
            "awkward_form": form.to_dict(),
        }
        return BodyKind.ragged, meta, _arrow_ipc_bytes(table)
    if isinstance(value, numpy.ndarray):
        arr = numpy.asarray(value)
        body = numpy.ascontiguousarray(arr).tobytes()
        return (
            BodyKind.ndarray,
            {
                "dtype": arr.dtype.descr if arr.dtype.fields else arr.dtype.str,
                "shape": list(arr.shape),
            },
            body,
        )
    if isinstance(value, pandas.DataFrame):
        table = pyarrow.Table.from_pandas(value, preserve_index=False)
        return BodyKind.arrow, {}, _arrow_ipc_bytes(table)
    if isinstance(value, pyarrow.Table):
        return BodyKind.arrow, {}, _arrow_ipc_bytes(value)
    todense = getattr(value, "todense", None)
    if callable(todense):
        return encode_value(todense())
    raise TypeError(f"Cannot encode write payload of type {type(value).__name__}")


def _arrow_ipc_bytes(table) -> bytes:
    "Serialize an Arrow table as an IPC file."
    import pyarrow

    sink = io.BytesIO()
    with pyarrow.ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue()


def _numpy_dtype_from_metadata(numpy, value):
    """Restore JSON-list dtype descriptors emitted by ``dtype.descr``."""
    if not isinstance(value, list):
        return numpy.dtype(value)
    fields = []
    for field in value:
        name, field_type, *shape = field
        if isinstance(name, list):
            name = tuple(name)
        if isinstance(field_type, list):
            field_type = _numpy_dtype_from_metadata(numpy, field_type)
        shape = [tuple(item) if isinstance(item, list) else item for item in shape]
        fields.append((name, field_type, *shape))
    return numpy.dtype(fields)


def _is_ragged(value) -> bool:
    "Whether ``value`` is a ragged/awkward array without importing either."
    value_type = type(value)
    return value_type.__name__ == "RaggedArray" or value_type.__module__.split(".")[
        0
    ] in {"ragged", "awkward"}
