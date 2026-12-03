"""Proxy-level tests for the read-as-uid broker.

These exercise the ticket/envelope protocol, the worker, the broker, and the
adapter proxy directly. They create their own temporary files and never touch
high-level Tiled machinery (no ``tiled serve``, no catalog, no HTTP, no sudo).
"""

from __future__ import annotations

import asyncio
import dataclasses
import io
import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from tiled.broker._brokers import (
    AbstractBroker,
    BrokerError,
    BrokerPermissionError,
    BrokerUnsupportedError,
)
from tiled.broker.adapter import BrokeredAdapter, supports_brokering
from tiled.broker.policy import BrokerRequestContextMiddleware, current_credentials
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
    ElevatorError,
    SudoElevator,
    TargetCredentials,
    UserSubprocessBroker,
    credentials_from_session_scope,
    resolve_broker,
)
from tiled.broker.user_subprocess_broker.worker import handle
from tiled.ndslice import NDBlock, NDSlice
from tiled.server.schemas import Asset as SchemaAsset
from tiled.server.schemas import DataSource as SchemaDataSource
from tiled.structures.core import StructureFamily


def _data_source_json(
    *,
    mimetype="application/x-npy",
    structure_family=StructureFamily.array,
    structure=None,
    assets=(),
    parameters=None,
    properties=None,
    asset_parameters=None,
):
    """A `tiled.structures.data_source.DataSource` in JSON form.

    Tickets carry the data source the way the catalog does, so the worker can
    rebuild it with Tiled's own ``from_json``.
    """
    params = list(asset_parameters or [])
    schema_assets = []
    for num, uri in enumerate(assets):
        parameter = params[num] if num < len(params) else "data_uri"
        schema_assets.append(
            SchemaAsset(
                data_uri=uri,
                is_directory=False,
                parameter=parameter,
                num=num if parameter == "data_uris" else None,
            )
        )
    ds = SchemaDataSource(
        structure_family=structure_family,
        structure=structure,
        mimetype=mimetype,
        parameters=parameters or {},
        properties=properties or {},
        assets=schema_assets,
    )
    return ds.model_dump(mode="json")


def _ticket(
    op=Op.read,
    args=(),
    kwargs=None,
    body_kind=None,
    body_meta=None,
    body=b"",
    specs=None,
    metadata=None,
    allowed_roots=(),
    writable_roots=(),
    **ds,
):
    return Ticket(
        data_source=_data_source_json(**ds),
        metadata=metadata,
        specs=specs or [],
        op=op,
        args=args,
        kwargs=kwargs or {},
        allowed_roots=tuple(str(root) for root in allowed_roots),
        writable_roots=tuple(str(root) for root in writable_roots),
        body_kind=body_kind,
        body_meta=body_meta or {},
        body=body,
    )


def _with_data_source(ticket, **changes):
    "Return a copy of ``ticket`` whose serialized data source has ``changes`` applied."
    data_source = {**ticket.data_source, **changes}
    return Ticket(**{**ticket.__dict__, "data_source": data_source})


def test_worker_normalizes_structure_family_without_structure():
    from tiled.broker.user_subprocess_broker.worker import (
        _data_source,
        _placeholder_node,
    )

    ticket = _ticket(structure=None)
    data_source = _data_source(ticket)

    assert data_source.structure_family is StructureFamily.array
    assert _placeholder_node(ticket, data_source.structure_family).structure_family is (
        StructureFamily.array
    )


@pytest.fixture
def npy_file(tmp_path):
    path = tmp_path / "data.npy"
    array = np.arange(24, dtype=np.float64).reshape(4, 6)
    np.save(path, array)
    return path, array


def _npy_ticket(path, op=Op.read, args=(), kwargs=None, structure="auto"):
    if structure == "auto":
        structure = _npy_structure_json(path)
    return _ticket(
        op=op,
        args=args,
        kwargs=kwargs,
        assets=[f"file://{path}"],
        structure=structure,
        metadata={"name": "test"},
        allowed_roots=(str(Path(path).parent),),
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


def test_ticket_roundtrip_preserves_adapter_choice():
    """The adapter class and its parameters survive the wire unchanged."""
    ticket = dataclasses.replace(
        _ticket(),
        adapter="package.module:MyAdapter",
        adapter_parameters={"readable_directories": ["/data"]},
    )
    restored = Ticket.from_json(ticket.to_json())
    assert restored.adapter == "package.module:MyAdapter"
    assert restored.adapter_parameters == {"readable_directories": ["/data"]}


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
    ticket = _with_data_source(ticket, mimetype="application/x-unknown")
    envelope = _envelope(_run_worker(ticket))
    assert not envelope.ok
    assert envelope.error_code == ErrorCode.Unsupported


def test_worker_rejects_non_file_scheme(tmp_path):
    ticket = _npy_ticket(tmp_path / "x.npy", structure=None)
    ticket = _with_data_source(
        ticket,
        assets=[
            {
                "data_uri": "s3://bucket/key",
                "is_directory": False,
                "parameter": "data_uri",
            }
        ],
    )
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


def _FakeDataSource(path, structure):
    "A ``DataSource`` descriptor for a single-file array."
    return SchemaDataSource(
        structure_family=StructureFamily.array,
        structure=structure,
        mimetype="application/x-npy",
        parameters={},
        properties={},
        assets=[
            SchemaAsset(
                data_uri=f"file://{path}", is_directory=False, parameter="data_uri"
            )
        ],
    )


def _npy_structure(path):
    from tiled.structures.array import ArrayStructure, BuiltinDtype

    arr = np.load(path)
    return ArrayStructure(
        shape=arr.shape,
        chunks=tuple((d,) for d in arr.shape),
        data_type=BuiltinDtype.from_numpy_dtype(arr.dtype),
    )


@pytest.mark.anyio
async def test_worker_uses_a_custom_adapter_named_in_the_ticket(npy_file):
    """A custom mimetype -- absent from the worker's default map -- still works.

    This is the whole point of bridging by name: the server resolved the class
    from its own registry, sent it in the ticket, and the worker imported it.
    """

    path, array = npy_file
    data_source = _FakeDataSource(path, _npy_structure(path))
    data_source.mimetype = _ImportableStubAdapter.mimetype
    adapter = BrokeredAdapter(
        UserSubprocessBroker(elevator=DirectElevator()),
        data_source,
        adapter=f"{_ImportableStubAdapter.__module__}:"
        f"{_ImportableStubAdapter.__qualname__}",
        adapter_parameters={},
        allowed_roots=(str(path.parent),),
    )
    token = current_credentials.set(TargetCredentials.from_uid(os.getuid()))
    try:
        result = await adapter.read(NDSlice(...))
    finally:
        current_credentials.reset(token)
    # The stub's sentinel value, so we know *its* read ran, not a built-in's.
    assert np.array_equal(result, np.full(array.shape, 7, dtype=np.int32))

    # And it is genuinely not in the worker's default mimetype map.
    from tiled.mimetypes import DEFAULT_ADAPTERS_BY_MIMETYPE

    assert _ImportableStubAdapter.mimetype not in DEFAULT_ADAPTERS_BY_MIMETYPE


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
        allowed_roots=(str(path.parent),),
    )
    # structure()/metadata() come from the descriptor, no worker involved.
    assert adapter.metadata() == {"k": "v"}
    assert adapter.structure().shape == array.shape

    token = current_credentials.set(TargetCredentials.from_uid(os.getuid()))
    try:
        result = await adapter.read(NDSlice(...))
    finally:
        current_credentials.reset(token)
    assert np.array_equal(result, array)


@pytest.mark.anyio
async def test_brokered_adapter_without_credentials_is_denied(npy_file):
    path, _ = npy_file
    data_source = _FakeDataSource(path, _npy_structure(path))
    adapter = BrokeredAdapter(
        UserSubprocessBroker(elevator=DirectElevator()),
        data_source,
        allowed_roots=[str(path.parent)],
    )
    token = current_credentials.set(None)
    try:
        with pytest.raises(BrokerPermissionError, match="explicitly mapped OS identity"):
            await adapter.read(NDSlice(...))
    finally:
        current_credentials.reset(token)


def test_supports_brokering_false_for_object_storage():
    class ds:
        structure_family = StructureFamily.array
        structure = None
        mimetype = "application/x-npy"
        parameters = {}
        properties = {}
        assets = [SchemaAsset(data_uri="s3://bucket/key.npy", is_directory=False)]

    assert not supports_brokering(ds)


# --------------------------------------------------------------------------- #
# Tables (Arrow envelope)
# --------------------------------------------------------------------------- #


def test_worker_roundtrip_table(tmp_path):
    path = tmp_path / "table.csv"
    df = pd.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
    df.to_csv(path, index=False)
    ticket = _ticket(
        mimetype="text/csv",
        structure_family=StructureFamily.table,
        assets=[f"file://{path}"],
        asset_parameters=["data_uris"],
        metadata={},
        allowed_roots=(str(tmp_path),),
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
    # An absolute path is run as-is, so existing sudoers rules keep working.
    assert broker.elevator._command == ["/usr/local/bin/tiled-broker-worker"]


def test_resolve_broker_accepts_qualified_entry_point():
    "A module:attribute broker runs as `python -I -m module`."
    import sys

    broker = resolve_broker("tiled.broker.user_subprocess_broker.worker:main")
    assert isinstance(broker, UserSubprocessBroker)
    assert isinstance(broker.elevator, SudoElevator)
    assert broker.elevator._command == [
        sys.executable,
        "-I",
        "-m",
        "tiled.broker.user_subprocess_broker.worker",
    ]


def test_resolve_broker_entry_point_honors_python():
    broker = UserSubprocessBroker(
        worker="tiled.broker.user_subprocess_broker.worker:main",
        python="/opt/py312/bin/python3.12",
    )
    assert broker.elevator._command == [
        "/opt/py312/bin/python3.12",
        "-I",
        "-m",
        "tiled.broker.user_subprocess_broker.worker",
    ]


@pytest.mark.parametrize(
    "value",
    [
        "some.other.module:main",  # not the worker module
        "tiled:x",  # wrong module and attribute
        "tiled.broker.user_subprocess_broker.worker:notmain",  # wrong callable
    ],
)
def test_resolve_broker_rejects_arbitrary_entry_points(value):
    """Only the worker module's `main` may be run as the target user.

    Allowing an arbitrary importable callable would let the server user choose
    the code that runs elevated.
    """
    with pytest.raises(ValueError, match="only supported qualified entry point"):
        resolve_broker(value)


def test_worker_requires_absolute_python():
    with pytest.raises(ValueError):
        UserSubprocessBroker(
            worker="tiled.broker.user_subprocess_broker.worker:main",
            python="python3",
        )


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
    with pytest.raises(ValueError):
        SudoElevator(command=["relative/exec", "-m", "x"])
    with pytest.raises(ValueError):
        SudoElevator(command=[])


@pytest.mark.anyio
async def test_sudo_elevator_builds_the_sudo_command(monkeypatch):
    """The argv handed to sudo names the target by name, uid, or not at all."""
    recorded = []

    class FakeProc:
        returncode = 0

        async def communicate(self, payload):
            return b"", b""

        async def wait(self):
            return 0

    async def fake_exec(*argv, **kwargs):
        recorded.append(argv)
        return FakeProc()

    monkeypatch.setitem(asyncio.__dict__, "create_subprocess_exec", fake_exec)
    sudo = SudoElevator(worker="/abs/worker")
    await sudo.run(b"", TargetCredentials.from_username("alice"))
    await sudo.run(b"", TargetCredentials.from_uid(4242))
    assert recorded[0][1:] == ("-n", "-u", "alice", "--", "/abs/worker")
    assert recorded[1][1:] == ("-n", "-u#4242", "--", "/abs/worker")
    with pytest.raises(ElevatorError):
        await sudo.run(b"", TargetCredentials())


@pytest.mark.anyio
async def test_sudo_elevator_runs_a_multi_arg_command(monkeypatch):
    "A `-m module` command reaches sudo as one exact argv."
    recorded = []

    class FakeProc:
        returncode = 0

        async def communicate(self, payload):
            return b"", b""

        async def wait(self):
            return 0

    async def fake_exec(*argv, **kwargs):
        recorded.append(argv)
        return FakeProc()

    monkeypatch.setitem(asyncio.__dict__, "create_subprocess_exec", fake_exec)
    sudo = SudoElevator(
        command=["/opt/py/bin/python", "-I", "-m", "tiled.broker.worker"]
    )
    await sudo.run(b"", TargetCredentials.from_username("alice"))
    assert recorded[0][1:] == (
        "-n",
        "-u",
        "alice",
        "--",
        "/opt/py/bin/python",
        "-I",
        "-m",
        "tiled.broker.worker",
    )


@pytest.mark.anyio
async def test_entry_point_worker_round_trips_via_direct_elevator(npy_file, tmp_path):
    "The `-I -m module` form actually starts the worker and returns data."
    import sys

    from tiled.broker.user_subprocess_broker.elevator import DirectElevator

    path, expected = npy_file
    elevator = DirectElevator(
        python=sys.executable,
        module="tiled.broker.user_subprocess_broker.worker",
    )
    broker = UserSubprocessBroker(elevator=elevator)
    adapter = BrokeredAdapter(
        broker,
        _FakeDataSource(path, _npy_structure(path)),
        allowed_roots=(str(path.parent),),
    )
    token = current_credentials.set(TargetCredentials.from_uid(os.getuid()))
    try:
        result = await adapter.read()
    finally:
        current_credentials.reset(token)
    np.testing.assert_array_equal(result, expected)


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
    credentials = TargetCredentials.from_uid(os.getuid())
    task = asyncio.create_task(
        broker.execute(_ticket(mimetype="test"), credentials)
    )
    while elevator.proc is None:
        await asyncio.sleep(0)
    await asyncio.sleep(0.05)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert elevator.proc.returncode is not None


def test_credentials_from_session_scope():
    """Only explicitly mapped OS identity fields are accepted."""

    class Scope:
        os_uid = 16282

    for scope in ({"os_username": "alice"}, {"os_uid": 16282}, Scope()):
        creds = credentials_from_session_scope(scope)
        assert creds is not None
        assert (creds.uid, creds.username) in {
            (16282, None),
            (None, "alice"),
        }
    creds = credentials_from_session_scope({"os_username": "alice"})
    assert (creds.uid, creds.username) == (None, "alice")
    for scope in (
        {"email": "a@example.org"},
        {"uid": 16282},
        {"username": "alice"},
        {"os_uid": "not-a-number"},
        {"os_username": "-alice"},
        None,
    ):
        assert credentials_from_session_scope(scope) is None


@pytest.mark.anyio
async def test_broker_request_context_is_reset_after_each_request():
    seen = []

    async def app(scope, receive, send):
        seen.append(current_credentials.get())
        current_credentials.set({"os_uid": 123})

    middleware = BrokerRequestContextMiddleware(app)
    token = current_credentials.set("outside-request")
    try:
        for _ in range(2):
            await middleware({"type": "http"}, None, None)
        assert seen == [None, None]
        assert current_credentials.get() == "outside-request"
    finally:
        current_credentials.reset(token)


@pytest.mark.anyio
async def test_broker_error_from_unsupported(tmp_path):
    path = tmp_path / "x.npy"
    np.save(path, np.zeros(1))
    broker = UserSubprocessBroker(elevator=DirectElevator())
    credentials = TargetCredentials.from_uid(os.getuid())
    # An unknown mimetype, and a ticket with no mimetype at all, are both
    # reported as `Unsupported` rather than crashing the worker.
    for changes in ({"mimetype": "application/x-nope"}, {"mimetype": None}):
        ticket = _with_data_source(_npy_ticket(path), **changes)
        with pytest.raises(BrokerError):
            await broker.execute(ticket, credentials)


def test_map_exception_reports_stable_error_codes():
    """Worker-side failures map onto the error codes the server turns into HTTP."""
    import errno

    from tiled.broker.user_subprocess_broker.worker import _map_exception

    assert _map_exception(PermissionError()).code is ErrorCode.PermissionDenied
    assert _map_exception(FileNotFoundError()).code is ErrorCode.NotFound
    assert _map_exception(IndexError()).code is ErrorCode.IndexOutOfBounds
    assert _map_exception(OSError(errno.EACCES, "")).code is ErrorCode.PermissionDenied
    assert _map_exception(OSError(errno.ENOENT, "")).code is ErrorCode.NotFound
    assert _map_exception(ValueError("bad shape")).code is ErrorCode.ShapeMismatch
    assert _map_exception(RuntimeError("boom")).code is ErrorCode.Internal


# --------------------------------------------------------------------------- #
# Writes (same subprocess + permission enforcement as reads)
# --------------------------------------------------------------------------- #


def _zarr_data_source(path):
    """A ``DataSource`` descriptor for a Zarr array on disk.

    A real :class:`tiled.server.schemas.DataSource`, so it serializes the way the
    catalog's does (``model_dump``) when a broker builds a ticket.
    """
    return SchemaDataSource(
        structure_family=StructureFamily.array,
        structure=None,
        mimetype="application/x-zarr",
        parameters={},
        properties={},
        assets=[
            SchemaAsset(
                data_uri=f"file://{path}", is_directory=False, parameter="data_uri"
            )
        ],
    )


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
    return BrokeredAdapter(
        UserSubprocessBroker(elevator=DirectElevator()),
        ds,
        allowed_roots=(str(Path(path).parent),),
        writable_roots=(str(Path(path).parent),),
    )


def test_write_body_roundtrips_through_ticket():
    from tiled.broker.types import decode_message, encode_message
    from tiled.broker.user_subprocess_broker.wire import decode_value, encode_value

    data = np.arange(16.0).reshape(4, 4)
    kind, meta, body = encode_value(data)
    ticket = _ticket(op=Op.write, body_kind=kind, body_meta=meta, body=body)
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


def test_wire_structured_dtype_roundtrip():
    from tiled.broker.user_subprocess_broker.wire import decode_value, encode_value

    dtype = np.dtype([("index", "i4"), ("vector", "f8", (2,))])
    data = np.zeros(3, dtype=dtype)
    data["index"] = [2, 4, 6]
    data["vector"] = [[1.0, 2.0], [3.0, 4.0], [5.0, 6.0]]

    kind, meta, body = encode_value(data)
    restored = decode_value(kind, meta, body)

    assert restored.dtype == dtype
    np.testing.assert_array_equal(restored, data)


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
    write_ticket = _ticket(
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
        _ticket(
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
    ticket = _ticket(
        mimetype="application/x-slice-test",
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


def test_worker_append_partition_dispatches_partition_and_data():
    from tiled.broker.user_subprocess_broker.wire import encode_value
    from tiled.broker.user_subprocess_broker.worker import _perform

    class Appender:
        def append_partition(self, partition, data):
            self.call = (partition, data)

    data = pd.DataFrame({"a": [7], "b": ["new"]})
    kind, meta, body = encode_value(data)
    adapter = Appender()
    ticket = _ticket(
        mimetype="text/csv",
        structure_family=StructureFamily.table,
        op=Op.append_partition,
        args=(2,),
        body_kind=kind,
        body_meta=meta,
        body=body,
    )

    _perform(adapter, ticket)

    assert adapter.call[0] == 2
    pd.testing.assert_frame_equal(adapter.call[1], data)


def test_worker_rejects_write_without_body_kind():
    from tiled.broker.user_subprocess_broker.worker import WorkerError, _perform

    ticket = _ticket(mimetype="application/x-slice-test", op=Op.write)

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
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))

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
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))

    await adapter.write(np.full((4, 4), 5.0))
    assert np.all(z[:] == 5.0)


@pytest.mark.anyio
async def test_broker_patch_returns_new_shape_and_chunks(tmp_path):
    path = tmp_path / "a.zarr"
    _make_zarr(path)
    adapter = _zarr_adapter(path)
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))

    shape, chunks = await adapter.patch(np.full((2, 2), 9.0), (1, 1), False)
    assert tuple(shape) == (4, 4)
    assert tuple(tuple(c) for c in chunks) == ((2, 2), (2, 2))


@pytest.mark.anyio
async def test_broker_write_permission_denied(tmp_path):
    "Writing into a directory the worker cannot write is a PermissionError."
    path = tmp_path / "a.zarr"
    _make_zarr(path)
    adapter = _zarr_adapter(path)
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))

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
        assert _ticket(mimetype="m", op=op).is_write
    for op in (Op.read, Op.read_block):
        assert not _ticket(mimetype="m", op=op).is_write


# --------------------------------------------------------------------------- #
# write_partition (multi-partition tables)
# --------------------------------------------------------------------------- #


def _parquet_source(paths, structure):
    """A ``DataSource`` descriptor for a multi-asset (partitioned) table."""
    return SchemaDataSource(
        structure_family=StructureFamily.table,
        structure=structure,
        mimetype="application/x-parquet",
        parameters={},
        properties={},
        assets=[
            SchemaAsset(
                data_uri=f"file://{p}",
                is_directory=False,
                parameter="data_uris",
                num=num,
            )
            for num, p in enumerate(paths)
        ],
    )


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
        allowed_roots=(str(Path(paths[0]).parent),),
        writable_roots=(str(Path(paths[0]).parent),),
    )


def _make_parquet_partitions(tmp_path, npartitions=2, columns=("a", "b")):
    paths = []
    for i in range(npartitions):
        p = tmp_path / f"part{i}.parquet"
        pd.DataFrame({c: [0.0, 0.0] for c in columns}).to_parquet(p)
        paths.append(p)
    return paths


def _csv_table_adapter(path, df):
    """A ``DataSource`` descriptor for a CSV table, as the catalog registers it."""
    from tiled.broker.adapter import BrokeredAdapter
    from tiled.structures.table import TableStructure

    data_source = SchemaDataSource(
        structure_family=StructureFamily.table,
        structure=TableStructure.from_pandas(df),
        mimetype="text/csv",
        parameters={},
        properties={},
        assets=[
            SchemaAsset(
                data_uri=f"file://{path}",
                is_directory=False,
                parameter="data_uris",
                num=0,
            )
        ],
    )
    return BrokeredAdapter(
        UserSubprocessBroker(elevator=DirectElevator()),
        data_source,
        allowed_roots=(str(Path(path).parent),),
        writable_roots=(str(Path(path).parent),),
    )


@pytest.mark.anyio
async def test_brokered_adapter_reads_a_csv_table(tmp_path):
    """Tables read through the broker: whole, by field, by partition, by key."""
    df = pd.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
    path = tmp_path / "table.csv"
    df.to_csv(path, index=False)
    adapter = _csv_table_adapter(path, df)
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))

    whole = await adapter.read()
    pd.testing.assert_frame_equal(
        whole.reset_index(drop=True), df.reset_index(drop=True)
    )
    # A field selection reads only that column.
    assert list((await adapter.read(fields=["a"])).columns) == ["a"]
    # A single-partition read targets partition 0.
    assert (await adapter.read_partition(0)).shape == df.shape
    # `get(key)` yields a column adapter, like the concrete table adapters do.
    column = await adapter.get("a")
    assert column is not None
    assert np.array_equal(column.read(), df["a"].to_numpy())
    indexed_column = await adapter["a"]
    assert np.array_equal(indexed_column.read(), df["a"].to_numpy())
    assert await adapter.get("missing") is None


@pytest.mark.anyio
async def test_brokered_csv_append_partition(tmp_path):
    original = pd.DataFrame({"a": [1], "b": ["old"]})
    path = tmp_path / "table.csv"
    original.to_csv(path, index=False)
    adapter = _csv_table_adapter(path, original)
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))

    await adapter.append_partition(0, pd.DataFrame({"b": ["new"], "a": [2]}))

    pd.testing.assert_frame_equal(
        pd.read_csv(path), pd.DataFrame({"a": [1, 2], "b": ["old", "new"]})
    )


@pytest.mark.anyio
async def test_catalog_table_get_awaits_a_brokered_adapter(tmp_path):
    """`CatalogTableAdapter.get` must await: a brokered `get` is a coroutine."""

    from tiled.catalog.adapter import CatalogTableAdapter

    df = pd.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
    path = tmp_path / "table.csv"
    df.to_csv(path, index=False)
    brokered = _csv_table_adapter(path, df)

    catalog_adapter = object.__new__(CatalogTableAdapter)

    async def get_adapter():
        return brokered

    catalog_adapter.get_adapter = get_adapter
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))

    column = await catalog_adapter.get("a")
    assert np.array_equal(column.read(), df["a"].to_numpy())


@pytest.mark.anyio
async def test_catalog_container_keys_awaits_a_brokered_adapter(tmp_path):
    """`CatalogContainerAdapter` must await a brokered container's `keys()`.

    A brokered `keys` is a coroutine while a concrete container's is sync; the
    catalog path calls it through `ensure_awaitable` so both work.
    """
    from types import SimpleNamespace

    from tiled.catalog.adapter import CatalogContainerAdapter

    data_source = _hdf5_container(
        tmp_path, datasets={"scan_0001": np.arange(6).reshape(2, 3)}
    )
    brokered = BrokeredAdapter(
        UserSubprocessBroker(elevator=DirectElevator()),
        data_source,
        adapter="tiled.adapters.hdf5:HDF5Adapter",
        adapter_parameters={"dataset": "/"},
        allowed_roots=(str(tmp_path),),
    )
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))

    catalog_adapter = object.__new__(CatalogContainerAdapter)
    catalog_adapter.node = SimpleNamespace(data_sources=[object()])
    catalog_adapter.default_sorting_direction = 1

    async def get_adapter():
        return brokered

    catalog_adapter.get_adapter = get_adapter

    assert await catalog_adapter.keys_range() == ["scan_0001"]


@pytest.mark.anyio
async def test_broker_write_partition(tmp_path):
    columns = ["a", "b"]
    paths = _make_parquet_partitions(tmp_path)
    adapter = _parquet_adapter(paths, 2, columns)
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))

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
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))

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
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))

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


class _ImportableStubAdapter:
    """A module-level adapter, so it can be sent to the worker by name.

    Stands in for a *custom* adapter registered only in the server's own
    registry: the point is that the worker builds it too, without the worker
    knowing anything about it.
    """

    mimetype = "application/x-stub"

    @classmethod
    def from_catalog(cls, data_source, node, **parameters):
        from tiled.structures.array import ArrayStructure

        instance = cls()
        instance.structure = data_source.structure or ArrayStructure(
            shape=(1,), chunks=((1,),), data_type=None
        )
        instance.parameters = parameters
        return instance

    def read(self, *args, **kwargs):
        # Distinguishable from any built-in adapter's output.
        return np.full(self.structure.shape, 7, dtype=np.int32)


def _BareDataSource(uri, family=StructureFamily.array, structure=None):
    """A ``DataSource`` descriptor with no catalog involvement at all."""
    return SchemaDataSource(
        structure_family=family,
        structure=structure,
        mimetype="application/x-npy",
        parameters={},
        properties={},
        assets=[SchemaAsset(data_uri=uri, is_directory=False, parameter="data_uri")],
    )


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


def test_wrap_if_brokered_rejects_unsupported_file_operations():
    from tiled.broker import wrap_if_brokered

    broker = UserSubprocessBroker(elevator=DirectElevator())
    ds = _BareDataSource("file:///tmp/x.npy")
    with pytest.raises(BrokerUnsupportedError, match="standing queries"):
        wrap_if_brokered(broker, ds, has_standing_queries=True)
    sparse_ds = _BareDataSource("file:///tmp/x.npy", family=StructureFamily.sparse)
    with pytest.raises(BrokerUnsupportedError, match="not supported"):
        wrap_if_brokered(broker, sparse_ds)


def test_file_uri_containment_fails_closed_when_resolution_is_denied(
    tmp_path, monkeypatch
):
    from tiled.catalog.adapter import file_uris_outside_directories

    allowed = tmp_path / "allowed"
    inaccessible = allowed / "private"
    path = inaccessible / "data.npy"
    original_resolve = Path.resolve

    def resolve(self, *args, **kwargs):
        if self == inaccessible:
            raise PermissionError("cannot traverse")
        return original_resolve(self, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", resolve)
    uri = path.as_uri()

    assert file_uris_outside_directories([uri], [allowed]) == [uri]


def test_file_uri_containment_rejects_parent_traversal_and_symlink(tmp_path):
    from tiled.catalog.adapter import file_uris_outside_directories

    allowed = tmp_path / "allowed"
    outside = tmp_path / "outside"
    allowed.mkdir()
    outside.mkdir()
    (outside / "data.npy").touch()
    (allowed / "link").symlink_to(outside, target_is_directory=True)
    escaped_paths = [
        allowed / ".." / "outside" / "data.npy",
        allowed / "link" / "data.npy",
    ]
    uris = [path.as_uri() for path in escaped_paths]

    assert file_uris_outside_directories(uris, [allowed]) == uris


async def _catalog_adapter_for(adapter_cls, data_source=None, broker=None):
    """Build the adapter a catalog node would return, without a DB."""
    from types import SimpleNamespace

    from tiled.catalog.adapter import CatalogNodeAdapter
    from tiled.structures.core import Spec

    data_source = data_source or _BareDataSource("file:///tmp/x.npy")
    context = SimpleNamespace(
        adapters_by_mimetype={data_source.mimetype: adapter_cls},
        broker=broker,
    )
    catalog_adapter = object.__new__(CatalogNodeAdapter)
    catalog_adapter.context = context
    catalog_adapter.node = SimpleNamespace(
        metadata_={}, specs=[{"name": "xdi", "version": None}]
    )
    catalog_adapter.specs = [Spec("xdi")]
    catalog_adapter.queries = []

    async def data_sources(*, include_assets):
        return [data_source]

    async def require_readable(asset_uris):
        return None

    catalog_adapter.data_sources = data_sources
    catalog_adapter._require_external_is_not_in_sql_storage = lambda data_source: None
    catalog_adapter._require_readable = require_readable

    return await catalog_adapter.get_adapter()


async def _catalog_ticket_for(adapter_cls, data_source=None):
    """Build the ticket a catalog node would hand the broker, without a DB."""
    adapter = await _catalog_adapter_for(
        adapter_cls,
        data_source,
        broker=UserSubprocessBroker(elevator=DirectElevator()),
    )
    return adapter._make_ticket("read")


@pytest.mark.anyio
async def test_catalog_get_adapter_stays_in_process_without_broker():
    adapter = await _catalog_adapter_for(_ImportableStubAdapter)

    assert isinstance(adapter, _ImportableStubAdapter)
    np.testing.assert_array_equal(adapter.read(), np.array([7], dtype=np.int32))


@pytest.mark.anyio
async def test_catalog_ticket_carries_the_resolved_adapter_class():
    """A custom adapter (server registry only) reaches the worker by name."""
    from tiled.broker.user_subprocess_broker.worker import _adapter_class_for

    ticket = await _catalog_ticket_for(_ImportableStubAdapter)

    assert ticket.adapter.endswith(":_ImportableStubAdapter")
    # The worker resolves exactly that class -- this is the custom-mimetype path.
    assert _adapter_class_for(ticket, ticket.data_source["mimetype"]) is (
        _ImportableStubAdapter
    )


@pytest.mark.anyio
async def test_catalog_adapter_preserves_specs_for_worker():
    from tiled.broker.user_subprocess_broker.worker import (
        _data_source,
        _placeholder_node,
    )
    from tiled.structures.core import Spec

    class _LocalAdapter:
        @classmethod
        def from_catalog(cls, data_source, node, **parameters):
            return cls()

    ticket = await _catalog_ticket_for(_LocalAdapter)

    # A class defined inside a function cannot be imported by name; the catalog
    # sends nothing so the broker falls back to its own default rather than
    # handing the worker a reference that can never resolve.
    assert ticket.adapter is None
    assert ticket.specs == [{"name": "xdi", "version": None}]
    worker_data_source = _data_source(ticket)
    assert _placeholder_node(ticket, worker_data_source.structure_family).specs == [
        Spec("xdi")
    ]


@pytest.mark.anyio
async def test_execute_resolves_scope_credentials():
    """The broker, not the caller, turns a session scope into an identity."""

    class RecordingElevator(Elevator):
        def __init__(self):
            self.credentials = None

        async def run(self, payload, credentials, *, timeout_s=30.0):
            self.credentials = credentials
            return encode_message(DataEnvelope(ok=True).to_json())

    elevator = RecordingElevator()
    broker = UserSubprocessBroker(elevator=elevator)
    ticket = Ticket(data_source={})

    # Only an explicitly mapped OS identity is resolved.
    await broker.execute(ticket, credentials={"os_uid": 16282, "email": "a@x.org"})
    assert elevator.credentials.uid == 16282
    # Generic identity claims and missing identities must not fall back to the
    # server user's identity.
    for scope in ({"uid": os.getuid()}, {"email": "a@x.org"}, None):
        with pytest.raises(BrokerPermissionError):
            await broker.execute(ticket, credentials=scope)
    # A pre-resolved identity is passed through untouched.
    await broker.execute(ticket, credentials=TargetCredentials.from_uid(4242))
    assert elevator.credentials.uid == 4242


def test_wrap_if_brokered_skips_non_file_and_rejects_standing_queries():
    from tiled.broker import wrap_if_brokered

    broker = UserSubprocessBroker(elevator=DirectElevator())
    object_ds = _BareDataSource("memory://blob", family=StructureFamily.bytes)
    assert wrap_if_brokered(broker, object_ds) is None
    file_ds = _BareDataSource("file:///tmp/x.npy")
    with pytest.raises(BrokerUnsupportedError, match="standing queries"):
        wrap_if_brokered(broker, file_ds, has_standing_queries=True)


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
    await adapter.append_partition(2, data)
    assert broker.calls[0][0] == Op.write
    assert broker.calls[0][1] is data
    assert broker.calls[1][0] == Op.append_partition
    assert broker.calls[1][1] is data


# --------------------------------------------------------------------------- #
# Format matrix: every built-in adapter reads through the worker
# --------------------------------------------------------------------------- #


def _array_structure(array, chunks=None):
    from tiled.structures.array import ArrayStructure, BuiltinDtype

    return ArrayStructure(
        shape=array.shape,
        chunks=chunks or tuple((d,) for d in array.shape),
        data_type=BuiltinDtype.from_numpy_dtype(array.dtype),
    )


def _single_asset(
    uri, family, structure, mimetype, *, parameter="data_uri", directory=False
):
    return SchemaDataSource(
        structure_family=family,
        structure=structure,
        mimetype=mimetype,
        parameters={},
        properties={},
        assets=[
            SchemaAsset(
                data_uri=uri,
                is_directory=directory,
                parameter=parameter,
            )
        ],
    )


def _npy_case(tmp_path):
    array = np.arange(12.0).reshape(3, 4)
    path = tmp_path / "a.npy"
    np.save(path, array)
    data_source = _single_asset(
        f"file://{path}",
        StructureFamily.array,
        _array_structure(array),
        "application/x-npy",
    )
    return data_source, array


def _tiff_case(tmp_path):
    tifffile = pytest.importorskip("tifffile")
    array = np.arange(64, dtype="uint16").reshape(8, 8)
    path = tmp_path / "a.tiff"
    tifffile.imwrite(path, array)
    data_source = _single_asset(
        f"file://{path}", StructureFamily.array, _array_structure(array), "image/tiff"
    )
    return data_source, array


def _jpeg_case(tmp_path):
    Image = pytest.importorskip("PIL.Image")
    array = np.arange(64, dtype="uint8").reshape(8, 8)
    path = tmp_path / "a.jpg"
    Image.fromarray(array).save(path, quality=95)
    with Image.open(path) as opened:
        expected = np.array(opened)
    data_source = _single_asset(
        f"file://{path}",
        StructureFamily.array,
        _array_structure(expected),
        "image/jpeg",
    )
    return data_source, expected


def _zarr_case(tmp_path):
    zarr = pytest.importorskip("zarr")
    array = np.arange(16.0).reshape(4, 4)
    path = tmp_path / "a.zarr"
    store = zarr.create_array(
        store=str(path), shape=(4, 4), chunks=(2, 2), dtype="float64"
    )
    store[:] = array
    data_source = _single_asset(
        f"file://{path}",
        StructureFamily.array,
        _array_structure(array, ((2, 2), (2, 2))),
        "application/x-zarr",
        directory=True,
    )
    return data_source, array


def _hdf5_case(tmp_path):
    h5py = pytest.importorskip("h5py")
    array = np.arange(24, dtype="float64").reshape(2, 3, 4)
    path = tmp_path / "a.h5"
    with h5py.File(path, "w") as handle:
        handle.create_dataset("data", data=array)
    data_source = _single_asset(
        f"file://{path}",
        StructureFamily.array,
        _array_structure(array),
        "application/x-hdf5",
    )
    # The dataset name is a data-source parameter, as the catalog records it.
    data_source.parameters = {"dataset": "data"}
    return data_source, array


def _table_case(tmp_path, fmt):
    from tiled.structures.table import TableStructure

    frame = pd.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
    if fmt == "csv":
        path = tmp_path / "t.csv"
        frame.to_csv(path, index=False)
        mimetype = "text/csv"
    elif fmt == "parquet":
        path = tmp_path / "t.parquet"
        frame.to_parquet(path)
        mimetype = "application/x-parquet"
    else:
        import pyarrow as pa
        import pyarrow.ipc as ipc

        path = tmp_path / "t.arrow"
        table = pa.table(frame)
        with pa.OSFile(str(path), "wb") as sink:
            with ipc.new_file(sink, table.schema) as writer:
                writer.write_table(table)
        mimetype = "application/vnd.apache.arrow.file"
    data_source = _single_asset(
        f"file://{path}",
        StructureFamily.table,
        TableStructure.from_pandas(frame),
        mimetype,
        parameter="data_uris",
    )
    return data_source, frame


_TABLE_FORMATS = frozenset({"csv", "parquet", "arrow"})


_CASES = {
    "npy": _npy_case,
    "tiff": _tiff_case,
    "jpeg": _jpeg_case,
    "zarr": _zarr_case,
    "hdf5": _hdf5_case,
    "csv": lambda tmp_path: _table_case(tmp_path, "csv"),
    "parquet": lambda tmp_path: _table_case(tmp_path, "parquet"),
    "arrow": lambda tmp_path: _table_case(tmp_path, "arrow"),
}


@pytest.mark.parametrize("fmt", sorted(_CASES))
@pytest.mark.anyio
async def test_builtin_adapter_reads_through_the_worker(tmp_path, fmt):
    """Every built-in array/table adapter reads real data via the broker.

    This makes the "any supported file type" claim checkable: the worker imports
    the adapter the catalog resolved and reads the file as the target uid. A
    format whose optional dependency is absent is skipped, not failed.
    """
    data_source, expected = _CASES[fmt](tmp_path)
    adapter = BrokeredAdapter(
        UserSubprocessBroker(elevator=DirectElevator()),
        data_source,
        allowed_roots=[str(tmp_path)],
    )
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))
    result = await adapter.read()

    if fmt in _TABLE_FORMATS:
        # Arrow-based formats round-trip text columns as pandas' StringDtype,
        # so compare values (and columns, shape) rather than the exact dtype.
        assert list(result.columns) == list(expected.columns)
        assert result.shape == expected.shape
        assert result.astype(object).values.tolist() == (
            expected.astype(object).values.tolist()
        )
    else:
        np.testing.assert_array_equal(np.asarray(result), expected)


def test_bytes_is_brokered_for_asset_downloads(tmp_path):
    """Bytes nodes are brokered via `read_asset`, so downloads run as the target.

    A bytes node has no adapter data accessor, but `/asset/bytes` reads the file
    in-process, which fails for a file only the target uid may open. The proxy
    implements `read_asset`, so bytes is brokerable and the download is gated.
    """
    from tiled.broker import wrap_if_brokered

    payload = b"opaque contents"
    path = tmp_path / "opaque.bin"
    path.write_bytes(payload)
    data_source = _single_asset(
        f"file://{path}", StructureFamily.bytes, None, "application/x-unregistered"
    )
    assert supports_brokering(data_source)
    broker = UserSubprocessBroker(elevator=DirectElevator())
    brokered = wrap_if_brokered(broker, data_source, allowed_roots=[str(tmp_path)])
    assert brokered is not None

    asset = SchemaAsset(data_uri=f"file://{path}", is_directory=False, id=1)
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))
    assert asyncio.run(brokered.read_asset(asset)) == payload


def test_child_descriptor_preserves_metadata_and_specs():
    from tiled.broker.user_subprocess_broker.worker import _child_envelope
    from tiled.structures.core import Spec

    child_spec = Spec("child-spec")

    class Child:
        structure_family = StructureFamily.array
        specs = [child_spec]

        def structure(self):
            return None

        def metadata(self):
            return {"child": "metadata"}

    class Parent:
        dataset = "/"

        def get(self, key):
            return Child()

        def child_adapter(self, key):
            return {
                "parameters": {"dataset": f"/{key}"},
                "adapter": None,
                "adapter_parameters": {"dataset": f"/{key}"},
            }

    descriptor = _child_envelope(Parent(), "data").meta["value"]
    parent = BrokeredAdapter(
        UserSubprocessBroker(elevator=DirectElevator()),
        _BareDataSource("file:///tmp/parent.h5", family=StructureFamily.container),
        metadata={"parent": True},
        specs=[Spec("parent-spec")],
    )
    child = parent._wrap_child(descriptor)

    assert child.metadata() == {"child": "metadata"}
    assert child.specs == [child_spec]


def test_worker_asset_download_rejects_symlink_escape(tmp_path):
    from tiled.broker.user_subprocess_broker.worker import (
        WorkerError,
        _read_asset_envelope,
    )

    allowed = tmp_path / "allowed"
    allowed.mkdir()
    outside = tmp_path / "outside.txt"
    outside.write_text("secret")
    (allowed / "link").symlink_to(outside)

    with pytest.raises(WorkerError) as exc_info:
        _read_asset_envelope(
            {"data_uri": f"file://{allowed}", "is_directory": True},
            "link",
            [str(allowed)],
        )
    assert exc_info.value.code is ErrorCode.PermissionDenied


def test_worker_asset_open_rejects_replaced_symlink(tmp_path):
    from tiled.broker.user_subprocess_broker.worker import (
        _read_regular_file_without_following_symlinks,
    )

    path = tmp_path / "asset.txt"
    path.write_text("allowed")
    resolved = path.resolve()
    outside = tmp_path / "outside.txt"
    outside.write_text("secret")
    path.unlink()
    path.symlink_to(outside)

    with pytest.raises(OSError):
        _read_regular_file_without_following_symlinks(resolved, tmp_path)


def test_worker_sandbox_denies_paths_outside_storage_root(tmp_path):
    allowed = tmp_path / "allowed"
    allowed.mkdir()
    inside = allowed / "inside.txt"
    inside.write_text("allowed")
    outside = tmp_path / "outside.txt"
    outside.write_text("outside")
    code = """
import sys
from tiled.broker.types import Ticket
from tiled.broker.user_subprocess_broker.worker import _apply_filesystem_sandbox

allowed, inside, outside = sys.argv[1:]
ticket = Ticket(data_source={"assets": []}, allowed_roots=(allowed,))
_apply_filesystem_sandbox(ticket)
assert open(inside).read() == "allowed"
try:
    open(outside).read()
except PermissionError:
    pass
else:
    raise AssertionError("the sandbox allowed a path outside storage")
"""
    result = subprocess.run(
        [sys.executable, "-c", code, str(allowed), str(inside), str(outside)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.anyio
async def test_direct_elevator_rejects_different_identity():
    import os

    from tiled.broker.user_subprocess_broker.elevator import ElevatorError

    with pytest.raises(ElevatorError, match="different OS identity"):
        await DirectElevator().run(b"", TargetCredentials.from_uid(os.getuid() + 1))


def test_container_data_source_is_brokerable():
    """A file-backed container (e.g. an HDF5 group) is proxied.

    Containers are brokered because their `keys()`/`get()` are gated by the same
    file permissions as their children's data: leaving them in-process would have
    the server enumerate a file only the target uid may open.
    """
    data_source = _single_asset(
        "file:///tmp/x.h5",
        StructureFamily.container,
        None,
        "application/x-hdf5",
    )
    assert supports_brokering(data_source)


def _hdf5_container(tmp_path, datasets, groups=None):
    """An HDF5 container data source, as the catalog would register it."""
    h5py = pytest.importorskip("h5py")
    groups = groups or {}
    path = tmp_path / "scan.h5"
    with h5py.File(path, "w") as handle:
        for key, array in datasets.items():
            handle.create_dataset(key, data=array)
        for key, children in groups.items():
            group = handle.create_group(key)
            for child_key, array in children.items():
                group.create_dataset(child_key, data=array)
    data_source = _single_asset(
        f"file://{path}",
        StructureFamily.container,
        None,
        "application/x-hdf5",
    )
    data_source.parameters = {"dataset": "/"}
    return data_source


@pytest.mark.anyio
async def test_brokered_hdf5_container_navigates_and_reads(tmp_path):
    """An HDF5 container is navigated *and* read entirely through the worker.

    This is the motivating case for brokering containers: `keys()`, `get()` of a
    child (array or nested group), and the child's `read()` all run as the target
    uid, so a file only that uid may open is still served -- and a uid that may
    not open it fails at the first step, exactly as POSIX says.
    """
    array = np.arange(12, dtype="uint16").reshape(3, 4)
    inner = np.ones((2, 2))
    data_source = _hdf5_container(
        tmp_path,
        datasets={"scan_0001": array},
        groups={"group_a": {"inner": inner}},
    )
    adapter = BrokeredAdapter(
        UserSubprocessBroker(elevator=DirectElevator()),
        data_source,
        adapter="tiled.adapters.hdf5:HDF5Adapter",
        adapter_parameters={"dataset": "/"},
        allowed_roots=(str(tmp_path),),
    )
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))

    assert sorted(await adapter.keys()) == ["group_a", "scan_0001"]

    child = await adapter.get("scan_0001")
    assert child.structure_family is StructureFamily.array
    np.testing.assert_array_equal(await child.read(), array)

    group = await adapter.get("group_a")
    assert group.structure_family is StructureFamily.container
    assert list(await group.keys()) == ["inner"]
    nested = await group.get("inner")
    np.testing.assert_array_equal(await nested.read(), inner)


def test_map_adapter_is_not_brokered():
    """`MapAdapter` is an in-memory mapping, not a file-backed data source.

    Its children are already-built adapters with no `file://` assets to hand a
    worker, so it has nothing to broker and `wrap_if_brokered` declines. It keeps
    working in-process, which is where a mapping of live adapters belongs.
    """
    from tiled.adapters.array import ArrayAdapter
    from tiled.adapters.mapping import MapAdapter
    from tiled.broker import wrap_if_brokered

    mapping = MapAdapter({"a": ArrayAdapter.from_array(np.arange(4.0))})
    assert not hasattr(mapping, "assets")
    assert not supports_brokering(mapping)
    broker = UserSubprocessBroker(elevator=DirectElevator())
    assert wrap_if_brokered(broker, mapping) is None
    # And it is a normal in-process container.
    assert list(mapping.keys()) == ["a"]
    np.testing.assert_array_equal(mapping["a"].read(), np.arange(4.0))


@pytest.mark.anyio
async def test_container_operations_all_route_through_the_broker(tmp_path):
    """`keys`, `get`, and the child's `read` are broker calls, not in-process.

    A container proxy must not open the file itself: every storage-touching
    step -- enumeration, child resolution, and the child's read -- is a ticket,
    so the target uid's permissions, not the server's, decide the outcome.
    """
    from tiled.broker._brokers import AbstractBroker

    data_source = _hdf5_container(
        tmp_path, datasets={"scan_0001": np.arange(6).reshape(2, 3)}
    )

    class Recording(AbstractBroker):
        def __init__(self, inner):
            self.inner = inner
            self.ops = []

        async def execute(self, ticket, credentials=None, payload=None):
            self.ops.append(str(ticket.op))
            return await self.inner.execute(ticket, credentials, payload)

    recording = Recording(UserSubprocessBroker(elevator=DirectElevator()))
    adapter = BrokeredAdapter(
        recording,
        data_source,
        adapter="tiled.adapters.hdf5:HDF5Adapter",
        adapter_parameters={"dataset": "/"},
        allowed_roots=(str(tmp_path),),
    )
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))

    await adapter.keys()
    child = await adapter.get("scan_0001")
    await child.read()

    assert recording.ops == ["keys", "get", "read"]


# --------------------------------------------------------------------------- #
# Worker: container ops via handle() (the subprocess path is out-of-process,
# so these exercise `_perform`'s container branches directly).
# --------------------------------------------------------------------------- #


def _container_ticket(tmp_path, op, args=(), **datasets):
    h5py = pytest.importorskip("h5py")
    path = tmp_path / "scan.h5"
    with h5py.File(path, "w") as handle:
        for key, array in datasets.items():
            handle.create_dataset(key, data=array)
    data_source = _data_source_json(
        mimetype="application/x-hdf5",
        structure_family=StructureFamily.container,
        assets=[f"file://{path}"],
        parameters={"dataset": "/"},
    )
    return Ticket(
        data_source=data_source,
        allowed_roots=(str(tmp_path),),
        adapter="tiled.adapters.hdf5:HDF5Adapter",
        adapter_parameters={"dataset": "/"},
        op=op,
        args=args,
    )


def test_worker_keys_op(tmp_path):
    """The worker answers `keys` for a container with its child names."""
    ticket = _container_ticket(tmp_path, Op.keys, a=np.arange(3), b=np.arange(4))
    envelope = _envelope(_run_worker(ticket))
    assert envelope.ok, envelope.error_message
    assert envelope.body_kind == BodyKind.json
    assert envelope.meta["value"] == ["a", "b"]


def test_worker_container_get_returns_a_child_descriptor(tmp_path):
    """A container `get` returns a rebuildable descriptor, not live data."""
    ticket = _container_ticket(tmp_path, Op.get, args=("a",), a=np.arange(3))
    envelope = _envelope(_run_worker(ticket))
    assert envelope.ok, envelope.error_message
    descriptor = envelope.meta["value"]
    assert descriptor["structure_family"] == "array"
    # The child is the same file, addressed by its dataset path (exactly as the
    # adapter's own `__getitem__` computes it, normalized to one leading `/`).
    assert descriptor["parameters"]["dataset"] == "/a"
    assert descriptor["structure"]["shape"] == [3]


@pytest.mark.anyio
async def test_container_items_pairs_keys_with_children(tmp_path):
    """`items()` yields (key, child-adapter) pairs, like a concrete container."""
    data_source = _hdf5_container(
        tmp_path, datasets={"a": np.arange(3), "b": np.arange(4)}
    )
    adapter = BrokeredAdapter(
        UserSubprocessBroker(elevator=DirectElevator()),
        data_source,
        adapter="tiled.adapters.hdf5:HDF5Adapter",
        adapter_parameters={"dataset": "/"},
        allowed_roots=(str(tmp_path),),
    )
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))

    pairs = await adapter.items()
    assert [key for key, _ in pairs] == ["a", "b"]
    for (key, child), expected in zip(pairs, (np.arange(3), np.arange(4))):
        assert child.structure_family is StructureFamily.array
        np.testing.assert_array_equal(await child.read(), expected)


def test_brokered_adapter_exposes_specs_as_attribute():
    """`specs` is an attribute, matching the catalog the server reads it from.

    The server does `entry.specs or []`; a method would make that a bound method
    and raise `'method' object is not iterable` on every data response.
    """
    from tiled.structures.core import Spec

    data_source = _single_asset(
        "file:///tmp/x", StructureFamily.array, _array_structure(np.arange(3)), "x"
    )
    specs = [Spec(name="test")]
    adapter = BrokeredAdapter(
        UserSubprocessBroker(elevator=DirectElevator()), data_source, specs=specs
    )
    assert not callable(adapter.specs)
    assert list(adapter.specs) == specs
    # structure/metadata remain methods (the catalog calls them).
    assert callable(adapter.structure)
    assert callable(adapter.metadata)


def test_ticket_encodes_none_argument():
    """A `None` argument (e.g. a child lookup with `fields=None`) survives JSON."""
    ticket = Ticket(
        data_source={"structure_family": "array"},
        allowed_roots=("/data",),
        writable_roots=("/data/write",),
        op=Op.get,
        args=(0, None),
    )
    restored = Ticket.from_json(ticket.to_json())
    assert restored.args == (0, None)
    assert restored.allowed_roots == ("/data",)
    assert restored.writable_roots == ("/data/write",)


def test_ticket_encodes_none_kwarg():
    ticket = Ticket(
        data_source={"structure_family": "array"},
        op=Op.read,
        kwargs={"fields": None},
    )
    assert Ticket.from_json(ticket.to_json()).kwargs == {"fields": None}


def test_worker_derives_child_addressing(tmp_path):
    """The broker derives an HDF5 child's dataset path from the parent itself.

    The adapters are unmodified, so there is no `child_adapter` hook. The worker
    computes the child's address from the parent's own `dataset` convention: a
    child is the dataset at ``<parent>/<key>``, rebuilt with the parent's kwargs.
    """
    pytest.importorskip("h5py")
    from tiled.adapters.hdf5 import HDF5Adapter
    from tiled.broker.user_subprocess_broker.worker import _derive_child_addressing

    path = tmp_path / "scan.h5"
    import h5py

    with h5py.File(path, "w") as handle:
        handle.create_dataset("a", data=np.arange(3))
        group = handle.create_group("grp")
        group.create_dataset("inner", data=np.arange(2))

    root = HDF5Adapter.from_uris(f"file://{path}", dataset="/")
    description = _derive_child_addressing(root, "a", root["a"])
    assert description["parameters"] == {"dataset": "/a"}
    assert description["adapter"] == "tiled.adapters.hdf5:HDF5ArrayAdapter"

    # A non-container parent (no `dataset` convention) derives nothing and the
    # child inherits the parent adapter.
    class _Parent:
        pass

    assert _derive_child_addressing(_Parent(), "anything", object()) == {
        "parameters": {},
        "adapter": None,
        "adapter_parameters": None,
    }


def test_supports_brokering_rejects_unknown_family():
    """Unsupported file-backed families are rejected instead of read in-process."""
    from types import SimpleNamespace

    from tiled.broker import wrap_if_brokered
    from tiled.broker._brokers import BrokerUnsupportedError

    data_source = SimpleNamespace(
        structure_family="not-a-family",
        assets=[SimpleNamespace(data_uri="file:///tmp/x")],
    )
    assert not supports_brokering(data_source)
    with pytest.raises(BrokerUnsupportedError, match="not supported"):
        wrap_if_brokered(UserSubprocessBroker(elevator=DirectElevator()), data_source)


@pytest.mark.anyio
async def test_core_len_or_approx_accepts_async_keys(tmp_path):
    """`len_or_approx` counts keys for a tree with async `keys` and no `len`.

    The server's tree listing uses `len(tree)` and `tree.keys()[slice]`;
    a brokered container has neither a synchronous `keys` nor `__len__`, so
    both helpers must accept the async form.
    """
    from tiled.server.core import len_or_approx

    data_source = _hdf5_container(
        tmp_path, datasets={"a": np.arange(3), "b": np.arange(4)}
    )
    adapter = BrokeredAdapter(
        UserSubprocessBroker(elevator=DirectElevator()),
        data_source,
        adapter="tiled.adapters.hdf5:HDF5Adapter",
        adapter_parameters={"dataset": "/"},
        allowed_roots=(str(tmp_path),),
    )
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))
    assert not hasattr(adapter, "__len__")
    assert await len_or_approx(adapter, exact=True, threshold=-1) == 2


def test_file_uri_containment_fails_closed_when_resolution_is_denied(tmp_path):
    """An unreadable path is rejected when its actual containment is unknown.

    If resolution raises `PermissionError`, lexical path comparison is not
    sufficient to authorize a brokered read.
    """
    from tiled.catalog.adapter import file_uris_outside_directories

    root = tmp_path / "root"
    root.mkdir()
    inside = root / "sub" / "data.h5"
    # Directory exists but is not resolvable as this user (simulated by patching
    # Path.resolve to raise for paths under it, as EACCES would).
    (root / "sub").mkdir()

    real_resolve = Path.resolve

    def fake_resolve(self, *args, **kwargs):
        if self == root / "sub" or (root / "sub") in self.parents:
            raise PermissionError(13, "Permission denied")
        return real_resolve(self)

    import unittest.mock

    with unittest.mock.patch.object(Path, "resolve", fake_resolve):
        outside = file_uris_outside_directories([f"file://{inside}"], [str(root)])
    assert outside == [f"file://{inside}"]


def test_file_uris_outside_directories_rejects_lexically_outside(tmp_path):
    """An unreadable path that is lexically outside is still rejected."""
    from tiled.catalog.adapter import file_uris_outside_directories

    root = tmp_path / "root"
    root.mkdir()
    other = tmp_path / "other" / "data.h5"
    other.parent.mkdir()
    import unittest.mock

    real_resolve = Path.resolve

    def fake_resolve(self, *args, **kwargs):
        if self == tmp_path / "other" or (tmp_path / "other") in self.parents:
            raise PermissionError(13, "Permission denied")
        return real_resolve(self)

    with unittest.mock.patch.object(Path, "resolve", fake_resolve):
        outside = file_uris_outside_directories([f"file://{other}"], [str(root)])
    assert outside == [f"file://{other}"]


@pytest.mark.anyio
async def test_brokered_container_read_returns_self_and_walks(tmp_path):
    """A container `read()` is the container; the serializer walks it.

    The HDF5 serializer walks a container via `keys`/`items`/`__getitem__` and
    reads each leaf. For a brokered container those are all gated broker calls,
    so the whole file is exported without the server opening it.
    """
    from tiled.serialization.container import walk

    array = np.arange(6, dtype="uint8").reshape(2, 3)
    data_source = _hdf5_container(
        tmp_path, datasets={"scan": array}, groups={"grp": {"inner": np.ones(2)}}
    )
    adapter = BrokeredAdapter(
        UserSubprocessBroker(elevator=DirectElevator()),
        data_source,
        adapter="tiled.adapters.hdf5:HDF5Adapter",
        adapter_parameters={"dataset": "/"},
        allowed_roots=(str(tmp_path),),
    )
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))

    assert await adapter.read() is adapter

    async def filter_for_access(node, *args, **kwargs):
        return node

    leaves = {}
    async for key_path, leaf in walk(adapter, filter_for_access):
        leaves.setdefault(tuple(key_path), []).append(await leaf.read())
    assert tuple(["scan"]) in leaves
    np.testing.assert_array_equal(leaves[("scan",)][0], array)
    np.testing.assert_array_equal(leaves[("grp", "inner")][0], np.ones(2))


def test_inline_roundtrips_every_generic_family():
    """A self-contained MapAdapter tree round-trips for every data family.

    A MapAdapter child may be an ArrayAdapter, TableAdapter, or another
    MapAdapter whose leaves are any structure family. `_inline_tree` (worker)
    and `_adapter_from_inline` (server) must reconstruct all of them.
    """
    from tiled.adapters.array import ArrayAdapter
    from tiled.adapters.mapping import MapAdapter
    from tiled.adapters.table import TableAdapter
    from tiled.broker.adapter import _adapter_from_inline
    from tiled.broker.user_subprocess_broker.worker import _inline_tree

    pandas = pytest.importorskip("pandas")

    tree = MapAdapter(
        {
            "array": ArrayAdapter.from_array(np.arange(6).reshape(2, 3)),
            "table": TableAdapter.from_pandas(
                pandas.DataFrame({"a": [1, 2], "b": [3.0, 4.0]})
            ),
            "nested": MapAdapter(
                {"inner": ArrayAdapter.from_array(np.array([1.0, 0.0, 3.0]))}
            ),
        },
        metadata={"note": "top"},
    )

    rebuilt = _adapter_from_inline(_inline_tree(tree))

    assert sorted(rebuilt.keys()) == ["array", "nested", "table"]
    np.testing.assert_array_equal(rebuilt["array"].read(), np.arange(6).reshape(2, 3))
    pandas.testing.assert_frame_equal(
        rebuilt["table"].read().reset_index(drop=True),
        pandas.DataFrame({"a": [1, 2], "b": [3.0, 4.0]}),
    )
    assert rebuilt["nested"].structure_family is StructureFamily.container
    np.testing.assert_array_equal(
        rebuilt["nested"]["inner"].read(), np.array([1.0, 0.0, 3.0])
    )


def test_inline_roundtrips_ragged_and_awkward():
    """Ragged and awkward leaves also survive the inline path."""
    awkward = pytest.importorskip("awkward")
    from tiled.adapters.awkward import AwkwardAdapter
    from tiled.adapters.mapping import MapAdapter
    from tiled.adapters.ragged import RaggedAdapter
    from tiled.broker.adapter import _adapter_from_inline
    from tiled.broker.user_subprocess_broker.worker import _inline_tree

    ragged_tree = MapAdapter(
        {"ragged": RaggedAdapter.from_array(awkward.Array([[1, 2], [], [3, 4, 5]]))}
    )
    rebuilt_ragged = _adapter_from_inline(_inline_tree(ragged_tree))
    assert awkward.to_list(rebuilt_ragged["ragged"].read()) == [[1, 2], [], [3, 4, 5]]

    awkward_tree = MapAdapter(
        {"awkward": AwkwardAdapter.from_array(awkward.Array([[1, 2], [3, 4]]))}
    )
    rebuilt_awkward = _adapter_from_inline(_inline_tree(awkward_tree))
    assert awkward.to_list(rebuilt_awkward["awkward"].read()) == [[1, 2], [3, 4]]


def test_inline_roundtrips_sparse():
    """A sparse leaf keeps its COO form rather than being densified."""
    sparse = pytest.importorskip("sparse")
    from tiled.adapters.mapping import MapAdapter
    from tiled.adapters.sparse import COOAdapter
    from tiled.broker.adapter import _adapter_from_inline
    from tiled.broker.user_subprocess_broker.worker import _inline_tree

    coo = sparse.COO.from_numpy(np.array([[1, 0], [0, 2]]))
    tree = MapAdapter({"sparse": COOAdapter.from_coo(coo)})
    rebuilt = _adapter_from_inline(_inline_tree(tree))
    result = rebuilt["sparse"].read()
    np.testing.assert_array_equal(result.todense(), np.array([[1, 0], [0, 2]]))


@pytest.mark.anyio
async def test_spec_scan_child_is_inlined_not_reparsed(tmp_path):
    """A SPEC scan child is served inline, not rebuilt as the file container.

    `SpecAdapter` returns a `MapAdapter` of scans; a scan's child is another
    `MapAdapter` of column arrays. Brokering must not try to rebuild the scan
    from the file (which re-lists the scans); the child is in-memory, so the
    worker inlines it and the server rebuilds a real `MapAdapter`.
    """
    pytest.importorskip("tiled_photonic")
    import shutil
    from pathlib import Path as _Path

    source = _Path(
        "/home/burkedev/projects/photonic/tiled-adapters/tiled-photonic/"
        "testing/sample_data/spec/GM25_10_0114"
    )
    if not source.exists():
        pytest.skip("SPEC sample not available")
    spec_file = tmp_path / "scan.spec"
    shutil.copy(source, spec_file)

    data_source = _single_asset(
        f"file://{spec_file}", StructureFamily.container, None, "text/x-spec"
    )
    adapter = BrokeredAdapter(
        UserSubprocessBroker(elevator=DirectElevator()),
        data_source,
        adapter="tiled_photonic.adapters.spec_adapter:SpecAdapter",
        allowed_roots=(str(tmp_path),),
    )
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))

    scans = await adapter.keys()
    assert scans  # the file's scans, e.g. ['1', ...]
    scan = await adapter.get(scans[0])
    # Inlined: a real MapAdapter, not a brokered proxy re-parsing the file.
    assert scan.structure_family is StructureFamily.container
    columns = list(scan.keys())
    assert "Epoch" in columns or "Seconds" in columns
    column = scan[columns[0]]
    values = column.read()
    values = await values if asyncio.iscoroutine(values) else values
    assert len(values) > 0


@pytest.mark.anyio
async def test_hdf5_children_stay_file_backed(tmp_path):
    """A file-backed container's bytes are not inlined.

    An HDF5 array child has no `uris` of its own, so "no assets" would mistake
    it for in-memory. The `children_are_inline` opt-in keeps file-backed
    children brokered (rebuilt from the file), not inlined.
    """
    array = np.arange(4)
    data_source = _hdf5_container(tmp_path, datasets={"a": array})
    adapter = BrokeredAdapter(
        UserSubprocessBroker(elevator=DirectElevator()),
        data_source,
        adapter="tiled.adapters.hdf5:HDF5Adapter",
        adapter_parameters={"dataset": "/"},
        allowed_roots=(str(tmp_path),),
    )
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))
    child = await adapter.get("a")
    assert isinstance(child, BrokeredAdapter)
    np.testing.assert_array_equal(await child.read(), array)


@pytest.mark.anyio
async def test_brokered_container_serializes_to_json(tmp_path):
    """The JSON container serializer walks a brokered container without 500ing.

    Its own walk calls `node[key]` and `node.metadata()`; the former must be
    awaited for an async proxy.
    """
    from tiled.serialization.container import serialize_json

    data_source = _hdf5_container(
        tmp_path, datasets={"a": np.arange(3)}, groups={"grp": {"inner": np.ones(2)}}
    )
    adapter = BrokeredAdapter(
        UserSubprocessBroker(elevator=DirectElevator()),
        data_source,
        adapter="tiled.adapters.hdf5:HDF5Adapter",
        adapter_parameters={"dataset": "/"},
        allowed_roots=(str(tmp_path),),
    )
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))

    async def filter_for_access(node, *args, **kwargs):
        return node

    raw = await serialize_json("application/json", adapter, {}, filter_for_access)
    payload = json.loads(raw)
    assert "a" in payload["contents"]
    assert "grp" in payload["contents"]
    assert "inner" in payload["contents"]["grp"]["contents"]


@pytest.mark.anyio
async def test_get_entry_traverses_into_a_brokered_container(tmp_path):
    """Path traversal awaits a brokered container's async `__getitem__`.

    `get_entry` walks segment by segment; once it steps into a brokered
    container, the next hop is `entry[segment]`, which is a coroutine. Without
    awaiting it, any path of depth >= 3 fails with
    ``'coroutine' object has no attribute 'metadata'``.
    """
    from tiled.server.dependencies import get_entry

    outer = np.arange(4)
    inner = np.arange(3)
    root = BrokeredAdapter(
        UserSubprocessBroker(elevator=DirectElevator()),
        _hdf5_container(
            tmp_path, datasets={"outer": outer}, groups={"grp": {"inner": inner}}
        ),
        adapter="tiled.adapters.hdf5:HDF5Adapter",
        adapter_parameters={"dataset": "/"},
        allowed_roots=(str(tmp_path),),
    )
    current_credentials.set(TargetCredentials.from_uid(os.getuid()))

    # Two brokered hops: `BrokeredAdapter` has no `lookup_adapter`, so each
    # segment uses the (async) `__getitem__` the fix awaits.
    entry = await get_entry(
        "grp/inner",
        ["read:data"],
        principal=None,
        authn_access_tags=None,
        authn_scopes=[],
        root_tree=root,
        session_state={"os_uid": os.getuid()},
        metrics={},
    )
    assert entry.structure_family is StructureFamily.array
    np.testing.assert_array_equal(await entry.read(), inner)


def test_hdf5_child_dataset_path_is_normalized(tmp_path):
    """HDF5 child paths join with one `/`, whether the parent is root or not."""
    pytest.importorskip("h5py")
    from tiled.adapters.hdf5 import HDF5Adapter
    from tiled.broker.user_subprocess_broker.worker import _derive_child_addressing

    path = tmp_path / "scan.h5"
    import h5py

    with h5py.File(path, "w") as handle:
        group = handle.create_group("grp")
        group.create_dataset("inner", data=np.arange(2))

    for parent_dataset, expected in ((None, "/a"), ("/", "/a")):
        root = HDF5Adapter.from_uris(f"file://{path}", dataset=parent_dataset)
        described = _derive_child_addressing(root, "a", object())
        assert described["parameters"]["dataset"] == expected
    root = HDF5Adapter.from_uris(f"file://{path}", dataset="/grp")
    described = _derive_child_addressing(root, "inner", object())
    assert described["parameters"]["dataset"] == "/grp/inner"
