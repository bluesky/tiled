"""Proxy-level tests for the read-as-uid broker.

These exercise the ticket/envelope protocol, the worker, the broker, and the
adapter proxy directly. They create their own temporary files and never touch
high-level Tiled machinery (no ``tiled serve``, no catalog, no HTTP, no sudo).
"""

from __future__ import annotations

import io
import os
import stat

import numpy as np
import pandas as pd
import pytest

from tiled.broker._brokers import AbstractBroker, BrokerError
from tiled.broker.adapter import BrokeredAdapter, supports_brokering
from tiled.broker.policy import (
    TargetCredentials,
    current_target_credentials,
    resolve_target_credentials,
)
from tiled.broker.types import (
    BodyKind,
    DataEnvelope,
    ErrorCode,
    Op,
    Ticket,
    decode_message,
    encode_message,
)
from tiled.broker.user_subprocess_broker import (
    DirectElevator,
    Elevator,
    SudoElevator,
    UserSubprocessBroker,
    resolve_broker,
)
from tiled.broker.user_subprocess_broker.worker import handle
from tiled.ndslice import NDBlock, NDSlice
from tiled.structures.core import StructureFamily


@pytest.fixture
def npy_file(tmp_path):
    path = tmp_path / "data.npy"
    array = np.arange(24, dtype=np.float64).reshape(4, 6)
    np.save(path, array)
    return path, array


def _npy_ticket(path, op=Op.read, args=(), kwargs=None, structure="auto"):
    if structure == "auto":
        structure = _npy_structure_json(path)
    return Ticket(
        mimetype="application/x-npy",
        structure_family=StructureFamily.array,
        structure=structure,
        parameters={},
        properties={},
        assets=[f"file://{path}"],
        metadata={"name": "test"},
        specs=[],
        op=op,
        args=args,
        kwargs=kwargs or {},
    )


def _npy_structure_json(path):
    from tiled.broker.types import structure_to_json

    arr = np.load(path)
    from tiled.structures.array import ArrayStructure, BuiltinDtype

    return structure_to_json(
        ArrayStructure(
            shape=arr.shape,
            chunks=tuple((d,) for d in arr.shape),
            data_type=BuiltinDtype.from_numpy_dtype(arr.dtype),
        )
    )


def _run_worker(ticket):
    return handle(encode_message(ticket.to_json()))


def _envelope(raw) -> DataEnvelope:
    header, body = decode_message(raw)
    return DataEnvelope.from_json(header, body)


# --------------------------------------------------------------------------- #
# Framing
# --------------------------------------------------------------------------- #


def test_framing_roundtrip():
    header = {"ok": True, "body_kind": "ndarray", "meta": {"dtype": "<f8"}}
    body = b"\x00\x01\x02\x03"
    raw = encode_message(header, body)
    header2, body2 = decode_message(raw)
    assert header2["body_kind"] == "ndarray"
    assert body2 == body


def test_framing_rejects_truncated_body():
    raw = encode_message({"ok": True}, b"abc")
    # Corrupt: claim more body than is present.
    header, sep, body = raw.partition(b"\n")
    truncated = header.replace(b'"body_length":3', b'"body_length":99') + sep + body
    with pytest.raises(ValueError):
        decode_message(truncated)


def test_ticket_roundtrip_preserves_ndslice_and_block():
    ticket = _npy_ticket(
        "/tmp/x.npy",
        structure=None,
        op=Op.read_block,
        args=(NDBlock(0), NDSlice(slice(1, 3))),
        kwargs={"fields": ["a", "b"]},
    )
    restored = Ticket.from_json(ticket.to_json())
    assert restored.op == Op.read_block
    assert isinstance(restored.args[0], NDBlock)
    assert isinstance(restored.args[1], NDSlice)
    assert restored.args[1][0] == slice(1, 3)
    assert restored.kwargs["fields"] == ["a", "b"]


# --------------------------------------------------------------------------- #
# Worker
# --------------------------------------------------------------------------- #


def test_worker_roundtrip_array(npy_file):
    path, array = npy_file
    response = _run_worker(_npy_ticket(path))
    envelope = _envelope(response)
    assert envelope.ok, envelope.error_message
    assert envelope.body_kind == BodyKind.ndarray
    result = np.frombuffer(envelope.body, dtype=np.dtype(envelope.meta["dtype"]))
    assert np.array_equal(result.reshape(envelope.meta["shape"]), array)


def test_worker_read_slice(npy_file):
    path, array = npy_file
    ticket = _npy_ticket(path, op=Op.read, args=(NDSlice(slice(1, 3), slice(None)),))
    envelope = _envelope(_run_worker(ticket))
    assert envelope.ok, envelope.error_message
    result = np.frombuffer(envelope.body, dtype=np.dtype(envelope.meta["dtype"]))
    assert np.array_equal(result.reshape(envelope.meta["shape"]), array[1:3])


def test_worker_rejects_unknown_mimetype(tmp_path):
    path = tmp_path / "x.bin"
    path.write_bytes(b"\x00")
    ticket = _npy_ticket(path, structure=None)
    ticket = Ticket(**{**ticket.__dict__, "mimetype": "application/x-unknown"})
    envelope = _envelope(_run_worker(ticket))
    assert not envelope.ok
    assert envelope.error_code == ErrorCode.Unsupported


def test_worker_rejects_non_file_scheme(tmp_path):
    ticket = _npy_ticket(tmp_path / "x.npy", structure=None)
    ticket = Ticket(**{**ticket.__dict__, "assets": ["s3://bucket/key"]})
    envelope = _envelope(_run_worker(ticket))
    assert not envelope.ok
    assert envelope.error_code == ErrorCode.Unsupported


def test_worker_not_found(tmp_path):
    ticket = _npy_ticket(tmp_path / "missing.npy", structure=None)
    envelope = _envelope(_run_worker(ticket))
    assert not envelope.ok
    assert envelope.error_code == ErrorCode.NotFound


@pytest.mark.skipif(os.geteuid() == 0, reason="root bypasses file permissions")
def test_worker_permission_denied(tmp_path):
    path = tmp_path / "secret.npy"
    np.save(path, np.zeros(3))
    ticket = _npy_ticket(path)  # capture structure while still readable
    os.chmod(path, 0o000)
    try:
        envelope = _envelope(_run_worker(ticket))
    finally:
        os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)
    assert not envelope.ok
    assert envelope.error_code == ErrorCode.PermissionDenied


# --------------------------------------------------------------------------- #
# Broker (async, via the DirectElevator subprocess)
# --------------------------------------------------------------------------- #


@pytest.mark.anyio
async def test_broker_read_success(npy_file):
    path, array = npy_file
    broker = UserSubprocessBroker(elevator=DirectElevator())
    result = await broker.execute(
        _npy_ticket(path), TargetCredentials.from_uid(os.getuid())
    )
    assert np.array_equal(result, array)


@pytest.mark.anyio
async def test_broker_permission_denied_403(tmp_path):
    path = tmp_path / "secret.npy"
    np.save(path, np.zeros(3))
    ticket = _npy_ticket(path)  # capture structure while still readable
    os.chmod(path, 0o000)
    broker = UserSubprocessBroker(elevator=DirectElevator())
    try:
        with pytest.raises(PermissionError):
            await broker.execute(ticket, TargetCredentials.from_uid(os.getuid()))
    finally:
        os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)


@pytest.mark.anyio
async def test_broker_not_found(tmp_path):
    broker = UserSubprocessBroker(elevator=DirectElevator())
    with pytest.raises(FileNotFoundError):
        await broker.execute(
            _npy_ticket(tmp_path / "nope.npy", structure=None),
            TargetCredentials.from_uid(os.getuid()),
        )


@pytest.mark.anyio
async def test_broker_times_out(monkeypatch):
    import asyncio
    import sys

    class _SlowElevator(Elevator):
        async def run(self, payload, credentials, *, timeout_s=30.0):
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                "-c",
                "import time; time.sleep(5)",
                stdout=asyncio.subprocess.PIPE,
                stdin=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            from tiled.broker.user_subprocess_broker.elevator import _communicate

            return await _communicate(proc, payload, timeout_s)

    broker = UserSubprocessBroker(elevator=_SlowElevator(), timeout_s=0.2)
    with pytest.raises(BrokerError):
        await broker.execute(
            _npy_ticket("/tmp/x.npy", structure=None),
            TargetCredentials.from_uid(os.getuid()),
        )


# --------------------------------------------------------------------------- #
# BrokeredAdapter (the data-adapter proxy)
# --------------------------------------------------------------------------- #


class _FakeAsset:
    def __init__(self, uri):
        self.data_uri = uri


class _FakeDataSource:
    def __init__(self, path, structure):
        self.structure_family = StructureFamily.array
        self.structure = structure
        self.mimetype = "application/x-npy"
        self.parameters = {}
        self.properties = {}
        self.assets = [_FakeAsset(f"file://{path}")]


def _npy_structure(path):
    from tiled.structures.array import ArrayStructure, BuiltinDtype

    arr = np.load(path)
    return ArrayStructure(
        shape=arr.shape,
        chunks=tuple((d,) for d in arr.shape),
        data_type=BuiltinDtype.from_numpy_dtype(arr.dtype),
    )


@pytest.mark.anyio
async def test_brokered_adapter_read_block(npy_file):
    path, array = npy_file
    data_source = _FakeDataSource(path, _npy_structure(path))
    assert supports_brokering(data_source)
    adapter = BrokeredAdapter(
        UserSubprocessBroker(elevator=DirectElevator()),
        data_source,
        metadata={"k": "v"},
        specs=[],
    )
    # structure()/metadata() come from the descriptor, no worker involved.
    assert adapter.metadata() == {"k": "v"}
    assert adapter.structure().shape == array.shape

    token = current_target_credentials.set(TargetCredentials.from_uid(os.getuid()))
    try:
        result = await adapter.read(NDSlice(...))
    finally:
        current_target_credentials.reset(token)
    assert np.array_equal(result, array)


@pytest.mark.anyio
async def test_brokered_adapter_without_credentials_runs_as_current_user(npy_file):
    path, array = npy_file
    data_source = _FakeDataSource(path, _npy_structure(path))
    adapter = BrokeredAdapter(
        UserSubprocessBroker(elevator=DirectElevator()), data_source
    )
    current_target_credentials.set(None)
    result = await adapter.read(NDSlice(...))
    assert np.array_equal(result, array)


def test_supports_brokering_false_for_object_storage():
    class ds:
        structure_family = StructureFamily.array
        structure = None
        mimetype = "application/x-npy"
        parameters = {}
        properties = {}
        assets = [_FakeAsset("s3://bucket/key.npy")]

    assert not supports_brokering(ds)


# --------------------------------------------------------------------------- #
# Tables (Arrow envelope)
# --------------------------------------------------------------------------- #


def test_worker_roundtrip_table(tmp_path):
    path = tmp_path / "table.csv"
    df = pd.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
    df.to_csv(path, index=False)
    ticket = Ticket(
        mimetype="text/csv",
        structure_family=StructureFamily.table,
        parameters={},
        properties={},
        assets=[f"file://{path}"],
        asset_parameters=["data_uris"],
        metadata={},
        specs=[],
        op=Op.read,
        args=(),
        kwargs={},
    )
    envelope = _envelope(_run_worker(ticket))
    assert envelope.ok, envelope.error_message
    assert envelope.body_kind == BodyKind.arrow
    import pyarrow

    table = pyarrow.ipc.open_file(io.BytesIO(envelope.body)).read_all()
    result = table.to_pandas()
    assert list(result.columns) == ["a", "b"]
    assert result["a"].tolist() == [1, 2, 3]


# --------------------------------------------------------------------------- #
# Broker config + policy
# --------------------------------------------------------------------------- #


def test_resolve_broker_default_is_none():
    "No broker is the default; reads and writes stay in-process."
    assert resolve_broker(None) is None


def test_resolve_broker_path_is_user_process_broker_with_sudo():
    broker = resolve_broker("/usr/local/bin/tiled-broker-worker")
    assert isinstance(broker, UserSubprocessBroker)
    assert isinstance(broker.elevator, SudoElevator)


def test_resolve_broker_requires_absolute_path():
    with pytest.raises(ValueError):
        resolve_broker("relative/path")
    with pytest.raises(ValueError):
        resolve_broker("")


def test_resolve_broker_passes_through_instance():
    custom = UserSubprocessBroker(elevator=DirectElevator())
    assert resolve_broker(custom) is custom


def test_user_process_broker_is_an_abstract_broker():
    assert issubclass(UserSubprocessBroker, AbstractBroker)


def test_abstract_broker_cannot_be_instantiated():
    with pytest.raises(TypeError):
        AbstractBroker()  # missing `execute`


def test_resolve_broker_accepts_custom_abstract_broker():
    class CustomBroker(AbstractBroker):
        async def execute(self, ticket, credentials=None, payload=None):
            return "custom"

    custom = CustomBroker()
    assert resolve_broker(custom) is custom


def test_resolve_broker_rejects_non_broker():
    with pytest.raises(TypeError):
        resolve_broker(42)

    class DuckBroker:
        async def execute(self, ticket, credentials=None, payload=None):
            pass

    with pytest.raises(TypeError):
        resolve_broker(DuckBroker())


def test_sudo_elevator_requires_absolute_path():
    with pytest.raises(ValueError):
        SudoElevator(worker="relative/path")


@pytest.mark.anyio
async def test_cancelling_execute_propagates_and_kills_worker():
    import asyncio
    import sys

    from tiled.broker.user_subprocess_broker.elevator import _communicate

    class SleepingElevator(Elevator):
        proc = None

        async def run(self, payload, credentials, *, timeout_s=30.0):
            self.proc = await asyncio.create_subprocess_exec(
                sys.executable,
                "-c",
                "import time; time.sleep(60)",
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            return await _communicate(self.proc, payload, timeout_s)

    elevator = SleepingElevator()
    broker = UserSubprocessBroker(elevator=elevator)
    task = asyncio.create_task(
        broker.execute(Ticket(mimetype="test", structure_family=StructureFamily.array))
    )
    while elevator.proc is None:
        await asyncio.sleep(0)
    await asyncio.sleep(0.05)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert elevator.proc.returncode is not None


def test_resolve_target_credentials_reads_uid(monkeypatch):
    monkeypatch.setenv("TILED_ACCESS_BROKER", "1")

    class P:
        uid = 16282

    creds = resolve_target_credentials(P())
    assert creds is not None
    assert creds.uid == 16282


def test_resolve_target_credentials_identity_without_uid(monkeypatch):
    monkeypatch.setenv("TILED_ACCESS_BROKER", "1")

    class P:
        pass

    assert resolve_target_credentials(P()) is None
    assert resolve_target_credentials(None) is None


def test_resolve_target_credentials_off_switch(monkeypatch):
    monkeypatch.delenv("TILED_ACCESS_BROKER", raising=False)

    class P:
        uid = 1

    assert resolve_target_credentials(P()) is None


def test_broker_error_from_unsupported(tmp_path):
    path = tmp_path / "x.npy"
    np.save(path, np.zeros(1))
    ticket = _npy_ticket(path)
    ticket = Ticket(**{**ticket.__dict__, "mimetype": "application/x-nope"})

    async def _go():
        broker = UserSubprocessBroker(elevator=DirectElevator())
        with pytest.raises(BrokerError):
            await broker.execute(ticket, TargetCredentials.from_uid(os.getuid()))

    import anyio

    anyio.run(_go)


# --------------------------------------------------------------------------- #
# Writes (same subprocess + permission enforcement as reads)
# --------------------------------------------------------------------------- #


def _zarr_data_source(path):
    """A minimal DataSource-like descriptor for a Zarr array on disk."""

    class _Asset:
        def __init__(self, uri):
            self.data_uri = uri
            self.parameter = "data_uri"

    class _DataSource:
        def __init__(self, uri):
            self.mimetype = "application/x-zarr"
            self.structure_family = StructureFamily.array
            self.structure = None
            self.parameters = {}
            self.properties = {}
            self.assets = [_Asset(uri)]

    return _DataSource(f"file://{path}")


def _make_zarr(path, shape=(4, 4), chunks=(2, 2)):
    import zarr

    z = zarr.create_array(store=str(path), shape=shape, chunks=chunks, dtype="float64")
    z[:] = 0.0
    return z


def _zarr_adapter(path):
    from tiled.broker.adapter import BrokeredAdapter
    from tiled.structures.array import ArrayStructure, BuiltinDtype

    structure = ArrayStructure(
        shape=(4, 4),
        chunks=((2, 2), (2, 2)),
        data_type=BuiltinDtype.from_numpy_dtype(np.dtype("float64")),
    )
    ds = _zarr_data_source(path)
    ds.structure = structure
    return BrokeredAdapter(UserSubprocessBroker(elevator=DirectElevator()), ds)


def test_write_body_roundtrips_through_ticket():
    from tiled.broker.types import decode_message, encode_message
    from tiled.broker.user_subprocess_broker.wire import decode_value, encode_value

    data = np.arange(16.0).reshape(4, 4)
    kind, meta, body = encode_value(data)
    ticket = Ticket(
        mimetype="application/x-npy",
        structure_family=StructureFamily.array,
        op=Op.write,
        body_kind=kind,
        body_meta=meta,
        body=body,
    )
    header, raw = decode_message(encode_message(ticket.to_json(), ticket.body))
    decoded = Ticket.from_json(header, raw)
    assert decoded.body_kind == kind
    assert decoded.body == body
    restored = decode_value(decoded.body_kind, decoded.body_meta, decoded.body)
    assert np.array_equal(restored, data)


def test_wire_ndarray_roundtrips_including_zero_dimensional_values():
    from tiled.broker.user_subprocess_broker.wire import decode_value, encode_value

    for data in (np.arange(6).reshape(2, 3), np.array(3.5)):
        kind, meta, body = encode_value(data)
        restored = decode_value(kind, meta, body)

        assert isinstance(restored, np.ndarray)
        assert restored.shape == data.shape
        np.testing.assert_array_equal(restored, data)


def test_wire_dataframe_roundtrip():
    from tiled.broker.user_subprocess_broker.wire import decode_value, encode_value

    data = pd.DataFrame({"a": [1, 2], "b": ["x", "y"]})
    kind, meta, body = encode_value(data)

    assert kind == BodyKind.arrow
    pd.testing.assert_frame_equal(decode_value(kind, meta, body), data)


def test_wire_arrow_table_roundtrip():
    import pyarrow

    from tiled.broker.user_subprocess_broker.wire import decode_value, encode_value

    table = pyarrow.table({"a": [1, 2], "b": ["x", "y"]})
    kind, meta, body = encode_value(table)

    assert kind == BodyKind.arrow
    pd.testing.assert_frame_equal(decode_value(kind, meta, body), table.to_pandas())


def test_wire_ragged_roundtrip():
    import awkward

    from tiled.broker.user_subprocess_broker.wire import decode_value, encode_value
    from tiled.structures.ragged import make_ragged_array

    data = make_ragged_array([[1, 2], [3]])
    kind, meta, body = encode_value(data)
    restored = decode_value(kind, meta, body)

    assert kind == BodyKind.ragged
    assert awkward.array_equal(data._impl, restored._impl)


def test_wire_sparse_matrix_roundtrip():
    from tiled.broker.user_subprocess_broker.wire import decode_value, encode_value

    class SparseLike:
        def todense(self):
            return np.array([[0, 1], [2, 0]])

    data = SparseLike()
    kind, meta, body = encode_value(data)
    restored = decode_value(kind, meta, body)

    assert kind == BodyKind.ndarray
    np.testing.assert_array_equal(restored, data.todense())


def test_worker_roundtrips_ragged_values_through_shared_codec():
    import awkward

    from tiled.broker.user_subprocess_broker.wire import decode_envelope, encode_value
    from tiled.broker.user_subprocess_broker.worker import _perform
    from tiled.structures.ragged import make_ragged_array

    class RaggedAdapter:
        def write(self, data):
            self.data = data

        def read(self):
            return self.data

    data = make_ragged_array([[1, 2], [3]])
    kind, meta, body = encode_value(data)
    adapter = RaggedAdapter()
    write_ticket = Ticket(
        mimetype="application/x-ragged-test",
        structure_family=StructureFamily.ragged,
        op=Op.write,
        body_kind=kind,
        body_meta=meta,
        body=body,
    )
    _perform(adapter, write_ticket)

    envelope = _perform(
        adapter,
        Ticket(
            mimetype="application/x-ragged-test",
            structure_family=StructureFamily.ragged,
            op=Op.read,
        ),
    )
    restored = decode_envelope(envelope)

    assert awkward.array_equal(data._impl, restored._impl)


def test_worker_write_forwards_slice_keyword():
    from tiled.broker.user_subprocess_broker.wire import encode_value
    from tiled.broker.user_subprocess_broker.worker import _perform

    class SliceAwareAdapter:
        def __init__(self):
            self.data = np.zeros(4, dtype=int)

        def write(self, data, slice):
            self.data[slice] = data

    data = np.array([3, 5])
    kind, meta, body = encode_value(data)
    ticket = Ticket(
        mimetype="application/x-slice-test",
        structure_family=StructureFamily.array,
        op=Op.write,
        kwargs={"slice": slice(1, 3)},
        body_kind=kind,
        body_meta=meta,
        body=body,
    )
    header, raw_body = decode_message(encode_message(ticket.to_json(), ticket.body))
    ticket = Ticket.from_json(header, raw_body)
    adapter = SliceAwareAdapter()

    _perform(adapter, ticket)

    np.testing.assert_array_equal(adapter.data, [0, 3, 5, 0])


def test_worker_rejects_write_without_body_kind():
    from tiled.broker.user_subprocess_broker.worker import WorkerError, _perform

    ticket = Ticket(
        mimetype="application/x-slice-test",
        structure_family=StructureFamily.array,
        op=Op.write,
    )

    with pytest.raises(WorkerError, match="without a body_kind"):
        _perform(None, ticket)


def test_data_envelope_json_roundtrips_ok_and_error():
    envelopes = (
        DataEnvelope(ok=True, body_kind=BodyKind.json, meta={"value": [1, 2]}),
        DataEnvelope(
            ok=False,
            body_kind=BodyKind.none,
            error_code=ErrorCode.NotFound,
            error_message="missing",
        ),
    )

    for envelope in envelopes:
        assert DataEnvelope.from_json(envelope.to_json(), envelope.body) == envelope


@pytest.mark.anyio
async def test_broker_write_block(tmp_path):
    from tiled.ndslice import NDBlock

    path = tmp_path / "a.zarr"
    z = _make_zarr(path)
    adapter = _zarr_adapter(path)
    current_target_credentials.set(TargetCredentials.from_uid(os.getuid()))

    block = NDBlock(0)
    shape = block.shape_from_chunks(((2, 2), (2, 2)))
    data = np.arange(np.prod(shape), dtype="float64").reshape(shape)
    await adapter.write_block(data, block)

    # Read it back through the same brokered adapter.
    got = await adapter.read_block(NDBlock(0))
    assert got.shape == z[:2, :2].shape or got.size >= z[:2, :2].size
    assert np.array_equal(got[:2, :2], z[:2, :2])


@pytest.mark.anyio
async def test_broker_write_whole_array(tmp_path):
    path = tmp_path / "a.zarr"
    z = _make_zarr(path)
    adapter = _zarr_adapter(path)
    current_target_credentials.set(TargetCredentials.from_uid(os.getuid()))

    await adapter.write(np.full((4, 4), 5.0))
    assert np.all(z[:] == 5.0)


@pytest.mark.anyio
async def test_broker_patch_returns_new_shape_and_chunks(tmp_path):
    path = tmp_path / "a.zarr"
    _make_zarr(path)
    adapter = _zarr_adapter(path)
    current_target_credentials.set(TargetCredentials.from_uid(os.getuid()))

    shape, chunks = await adapter.patch(np.full((2, 2), 9.0), (1, 1), False)
    assert tuple(shape) == (4, 4)
    assert tuple(tuple(c) for c in chunks) == ((2, 2), (2, 2))


@pytest.mark.anyio
async def test_broker_write_permission_denied(tmp_path):
    "Writing into a directory the worker cannot write is a PermissionError."
    path = tmp_path / "a.zarr"
    _make_zarr(path)
    adapter = _zarr_adapter(path)
    current_target_credentials.set(TargetCredentials.from_uid(os.getuid()))

    # Remove write permission on the store for the (current) worker user.
    for root, dirs, files in os.walk(path):
        for name in files:
            os.chmod(os.path.join(root, name), 0o444)
        os.chmod(root, 0o555)
    try:
        with pytest.raises((PermissionError, BrokerError)):
            await adapter.write(np.full((4, 4), 1.0))
    finally:
        for root, dirs, files in os.walk(path):
            os.chmod(root, 0o755)
            for name in files:
                os.chmod(os.path.join(root, name), 0o644)


def test_is_write_flags():
    for op in (Op.write, Op.write_block, Op.write_partition, Op.patch):
        assert Ticket(
            mimetype="m", structure_family=StructureFamily.array, op=op
        ).is_write
    for op in (Op.read, Op.read_block):
        assert not Ticket(
            mimetype="m", structure_family=StructureFamily.array, op=op
        ).is_write


# --------------------------------------------------------------------------- #
# write_partition (multi-partition tables)
# --------------------------------------------------------------------------- #


def _parquet_source(paths, structure):
    """A DataSource-like descriptor for a multi-asset (partitioned) table."""

    class _Asset:
        def __init__(self, uri, num):
            self.data_uri = uri
            self.parameter = "data_uris"
            self.num = num

    class _DataSource:
        def __init__(self):
            self.mimetype = "application/x-parquet"
            self.structure_family = StructureFamily.table
            self.structure = structure
            self.parameters = {}
            self.properties = {}
            self.assets = [_Asset(f"file://{p}", i) for i, p in enumerate(paths)]

    return _DataSource()


def _parquet_adapter(paths, npartitions, columns):
    from tiled.broker.adapter import BrokeredAdapter
    from tiled.structures.table import TableStructure

    # Derive the Arrow schema from a frame with the same columns.
    template = pd.DataFrame({c: pd.Series(dtype="float64") for c in columns})
    structure = TableStructure.from_pandas(template)
    structure = TableStructure(
        arrow_schema=structure.arrow_schema,
        npartitions=npartitions,
        columns=columns,
    )
    return BrokeredAdapter(
        UserSubprocessBroker(elevator=DirectElevator()),
        _parquet_source(paths, structure),
    )


def _make_parquet_partitions(tmp_path, npartitions=2, columns=("a", "b")):
    paths = []
    for i in range(npartitions):
        p = tmp_path / f"part{i}.parquet"
        pd.DataFrame({c: [0.0, 0.0] for c in columns}).to_parquet(p)
        paths.append(p)
    return paths


@pytest.mark.anyio
async def test_broker_write_partition(tmp_path):
    columns = ["a", "b"]
    paths = _make_parquet_partitions(tmp_path)
    adapter = _parquet_adapter(paths, 2, columns)
    current_target_credentials.set(TargetCredentials.from_uid(os.getuid()))

    data = pd.DataFrame({"a": [1.5, 2.5], "b": [3.5, 4.5]})
    await adapter.write_partition(0, data)

    written = pd.read_parquet(paths[0])
    pd.testing.assert_frame_equal(
        written.reset_index(drop=True), data.reset_index(drop=True)
    )


@pytest.mark.anyio
async def test_broker_write_partition_targets_the_right_partition(tmp_path):
    "Writing partition 1 must leave partition 0 untouched."
    columns = ["a", "b"]
    paths = _make_parquet_partitions(tmp_path)
    original_part0 = pd.read_parquet(paths[0])
    adapter = _parquet_adapter(paths, 2, columns)
    current_target_credentials.set(TargetCredentials.from_uid(os.getuid()))

    data = pd.DataFrame({"a": [9.0], "b": [8.0]})
    await adapter.write_partition(1, data)

    pd.testing.assert_frame_equal(pd.read_parquet(paths[0]), original_part0)
    written = pd.read_parquet(paths[1])
    pd.testing.assert_frame_equal(
        written.reset_index(drop=True), data.reset_index(drop=True)
    )


@pytest.mark.anyio
async def test_broker_write_partition_permission_denied(tmp_path):
    "A partition the worker cannot write to is a PermissionError."
    columns = ["a", "b"]
    paths = _make_parquet_partitions(tmp_path)
    adapter = _parquet_adapter(paths, 2, columns)
    current_target_credentials.set(TargetCredentials.from_uid(os.getuid()))

    # Overwriting an existing partition only needs write permission on the
    # *file*, so remove that (and drop the file from the directory).
    os.chmod(paths[0], 0o444)
    try:
        with pytest.raises((PermissionError, BrokerError)):
            await adapter.write_partition(0, pd.DataFrame({"a": [1.0], "b": [2.0]}))
    finally:
        os.chmod(paths[0], 0o644)


# --------------------------------------------------------------------------- #
# Tree-adapter agnosticism: the broker seam works for any tree adapter
# --------------------------------------------------------------------------- #


class _BareDataSource:
    """A DataSource-like descriptor, with no catalog involvement at all."""

    def __init__(self, uri, family=StructureFamily.array, structure=None):
        class _Asset:
            data_uri = uri
            parameter = "data_uri"

        self.mimetype = "application/x-npy"
        self.structure_family = family
        self.structure = structure
        self.parameters = {}
        self.properties = {}
        self.assets = [_Asset()]


def test_wrap_if_brokered_none_when_no_broker():
    from tiled.broker import wrap_if_brokered

    ds = _BareDataSource("file:///tmp/x.npy")
    assert wrap_if_brokered(None, ds) is None


def test_wrap_if_brokered_returns_adapter_for_file_source():
    from tiled.broker import BrokeredAdapter, wrap_if_brokered

    ds = _BareDataSource("file:///tmp/x.npy")
    broker = UserSubprocessBroker(elevator=DirectElevator())
    adapter = wrap_if_brokered(broker, ds, metadata={"k": "v"}, specs=[])
    assert isinstance(adapter, BrokeredAdapter)
    assert adapter.metadata() == {"k": "v"}


def test_wrap_if_brokered_skips_non_file_and_standing_queries():
    from tiled.broker import wrap_if_brokered

    broker = UserSubprocessBroker(elevator=DirectElevator())
    object_ds = _BareDataSource("memory://blob", family=StructureFamily.bytes)
    assert wrap_if_brokered(broker, object_ds) is None
    file_ds = _BareDataSource("file:///tmp/x.npy")
    assert wrap_if_brokered(broker, file_ds, has_standing_queries=True) is None


def test_broker_interface_is_not_tied_to_subprocess():
    """A plain in-process broker -- no subprocess, no elevator -- just works."""

    class InProcessBroker(AbstractBroker):
        async def execute(self, ticket, credentials=None, payload=None):
            # Trivially "handle" a read by returning a constant; the point is
            # that nothing about the interface requires a worker process.
            return np.array([1, 2, 3])

    import anyio

    broker = InProcessBroker()
    adapter = BrokeredAdapter(broker, _BareDataSource("file:///tmp/x.npy"))

    result = anyio.run(adapter.read)
    assert np.array_equal(result, np.array([1, 2, 3]))


@pytest.mark.anyio
async def test_custom_broker_receives_write_payload():
    """Write payloads reach a custom broker as live objects, unencoded."""

    class RecordingBroker(AbstractBroker):
        def __init__(self):
            self.calls = []

        async def execute(self, ticket, credentials=None, payload=None):
            self.calls.append((ticket.op, payload))
            return None

    broker = RecordingBroker()
    adapter = BrokeredAdapter(broker, _BareDataSource("file:///tmp/x.zarr"))
    data = np.arange(4.0)
    await adapter.write(data)
    assert broker.calls[0][0] == Op.write
    assert broker.calls[0][1] is data
