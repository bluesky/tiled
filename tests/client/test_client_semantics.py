"""Client-side semantics of the synchronous client, checked against a server.

The protocol unit tests (`test_protocol*.py`) pin down what each request
looks like. These tests check what the client makes of the responses:
sorting and lookup under queries, the local item after a metadata change,
the fallback of an export to POST, and retries of the wide-table fetch.
"""

import io
import threading

import httpx2 as httpx
import numpy
import pandas
import pytest
import xarray

from tiled.client import Context, from_context
from tiled.client._protocol.request import RequestDraft
from tiled.client.logger import record_history
from tiled.client.xarray import (
    DaskDatasetClient,
    _WideTableFetcher,
    write_xarray_dataset,
)
from tiled.queries import KeyLookup
from tiled.structures.core import Spec
from tiled.validation_registration import ValidationRegistry

from .conftest import build_writable_app


def lower_case_keys(spec, metadata, entry, structure_family, structure):
    "A validator that modifies the metadata: it lower-cases the top-level keys."
    lowered = {key.lower(): value for key, value in metadata.items()}
    if lowered != metadata:
        return lowered


@pytest.fixture(scope="module")
def client(tmp_path_factory):
    "A client of one server shared by the module. Tests write under their own keys."
    validation_registry = ValidationRegistry()
    validation_registry.register(Spec("lowercase"), lower_case_keys)
    app = build_writable_app(
        tmp_path_factory.mktemp("client_semantics"),
        validation_registry=validation_registry,
    )
    with Context.from_app(app) as context:
        yield from_context(context)


def test_reverse_iteration_with_a_descending_key_prefix(client):
    container = client.create_container("sorting")
    for i in range(3):
        container.create_container(f"k{i}", metadata={"n": i})

    # A "-" prefix on the key means descending, as in the HTTP API.
    descending = container.sort(("-n", 1))
    assert list(descending) == ["k2", "k1", "k0"]
    assert list(descending.keys()[::-1]) == ["k0", "k1", "k2"]
    assert descending.keys().last() == "k0"
    assert list(container.sort(("-n", -1))) == ["k0", "k1", "k2"]


def test_lookup_within_a_key_lookup_search(client):
    container = client.create_container("lookup")
    container.create_container("k0")
    container.create_container("k1")

    results = container.search(KeyLookup("k0"))
    assert results["k0"].item["id"] == "k0"
    # "k1" exists in the container but not in the search results.
    with pytest.raises(KeyError):
        results["k1"]


def test_local_item_after_a_metadata_change(client):
    "After a change of metadata, the local item equals a freshly fetched one."
    container = client.create_container("metadata_changes")

    # A stale local copy: the patch applies to the stored metadata. The
    # validator modifies the result, so the server returns it.
    node = container.create_container("stale", specs=["lowercase"], metadata={"a": 1})
    stale = container["stale"]
    node.update_metadata({"added_elsewhere": 1})
    stale.patch_metadata(
        metadata_patch=[
            {"op": "remove", "path": "/added_elsewhere"},
            {"op": "add", "path": "/NEW", "value": 1},
        ]
    )
    assert stale.metadata == container["stale"].metadata == {"a": 1, "new": 1}

    # A patch of the specs only: adding the spec runs its validator, which
    # rewrites the metadata.
    node = container.create_container("specs_only", metadata={"Camel": 1})
    node.patch_metadata(specs_patch=[{"op": "add", "path": "/0", "value": "lowercase"}])
    assert node.metadata == container["specs_only"].metadata == {"camel": 1}
    assert node.specs == [Spec("lowercase")]

    # Specs given as `Spec` instances: the local item holds them in their
    # JSON form, like a fetched one.
    node = container.create_container("spec_instances")
    node.update_metadata(specs=[Spec("lowercase", version="1")])
    assert node.specs == container["spec_instances"].specs
    assert node.specs == [Spec("lowercase", version="1")]


# Zarr warns that it has no stable specification for structured dtypes.
@pytest.mark.filterwarnings("ignore:The data type .* does not have a Zarr V3")
def test_write_array_with_a_structured_dtype(client):
    array = numpy.array(
        [(1, 2.0), (3, 4.0)], dtype=[("count", "<i4"), ("value", "<f8")]
    )
    node = client.write_array(array, key="structured")
    # The structure describes the record field by field.
    assert node.dtype == array.dtype
    numpy.testing.assert_array_equal(node.read(), array)
    numpy.testing.assert_array_equal(client["structured"].read(), array)


def test_composite_read_with_a_scalar_variable(client):
    composite = client.create_container("composite", specs=["composite"])
    composite.write_array(numpy.arange(3), key="column")
    composite.write_array(numpy.float64(5.0), key="scalar")

    dataset = client["composite"].read(variables=["scalar", "column"])
    assert dataset["scalar"].dims == ()
    assert float(dataset["scalar"]) == 5.0
    assert dataset["column"].dims == ("dim0",)


@pytest.mark.parametrize("selection", ["fields", "columns"])
def test_export_falls_back_to_post_for_a_long_selection(client, monkeypatch, selection):
    names = [f"name_{i}" for i in range(5)]
    if selection == "fields":
        node = client.create_container("export_fields")
        for name in names:
            node.write_array(numpy.arange(2), key=name)
        export_format = "application/json"
    else:
        table = pandas.DataFrame({name: [1, 2] for name in names})
        node = client.write_table(table, key="export_columns")
        export_format = "text/csv"

    exported = {}
    for method, limit in {"GET": 10_000, "POST": 10}.items():
        monkeypatch.setattr(RequestDraft, "URL_CHARACTER_LIMIT", limit)
        buffer = io.BytesIO()
        with record_history() as history:
            node.export(buffer, **{selection: names[:3]}, format=export_format)
        (request,) = history.requests
        assert request.method == method
        exported[method] = buffer.getvalue().decode()
    # The POST selects the same names as the GET.
    assert exported["POST"] == exported["GET"]
    assert all(name in exported["GET"] for name in names[:3])
    assert names[4] not in exported["GET"]


class FailWideTableFetch(httpx.BaseTransport):
    """Answer the wide-table request with 503, a set number of times.

    The wide-table fetch is the one request that reads a container's `full`
    link as an Arrow table. Other requests pass through.
    """

    def __init__(self, wrapped, failures):
        self._wrapped = wrapped
        self._failures = failures
        self.attempts = 0

    def handle_request(self, request):
        if "/container/full/" in str(request.url):
            self.attempts += 1
            if self.attempts <= self._failures:
                return httpx.Response(503, request=request)
        return self._wrapped.handle_request(request)


@pytest.fixture
def wide_dataset(client):
    "A dataset of many short variables, and a transport wrapper around its client."
    key = "wide"
    if key not in client:
        dataset = xarray.Dataset(
            {f"var_{i}": ("time", numpy.arange(5) + i) for i in range(8)},
            coords={"time": numpy.arange(5)},
        )
        write_xarray_dataset(client, dataset, key=key)
    http_client = client.context.http_client
    original = http_client._transport

    def wrap(failures):
        http_client._transport = FailWideTableFetch(original, failures)
        return http_client._transport

    yield client[key], wrap
    http_client._transport = original


def test_wide_table_fetch_retries_a_transient_failure(wide_dataset, retries_enabled):
    node, wrap = wide_dataset
    transport = wrap(failures=1)
    dataset = node.read()
    # Two fetches (the data variables and the coordinates) and one retry.
    assert transport.attempts == 3
    numpy.testing.assert_array_equal(dataset["var_3"], numpy.arange(5) + 3)


class ReportingLock:
    "A lock that reports each caller that reaches it, waiting ones included."

    def __init__(self):
        self._lock = threading.Lock()
        self.arrivals = threading.Semaphore(0)

    def __enter__(self):
        self.arrivals.release()
        self._lock.acquire()

    def __exit__(self, *exc_info):
        self._lock.release()


def test_wide_table_fetch_fails_once_for_waiting_tasks(wide_dataset, retries_enabled):
    node, wrap = wide_dataset
    transport = wrap(failures=1_000)
    fetcher = _WideTableFetcher(node.context, node.item["links"]["full"])
    fetcher.variables.append("var_0")
    fetcher._lock = ReportingLock()
    # Hold the first request until every task has reached the lock.
    all_waiting = threading.Event()
    real_handle_request = transport.handle_request

    def handle_request(request):
        assert all_waiting.wait(timeout=5)
        return real_handle_request(request)

    transport.handle_request = handle_request

    errors = []

    def task():
        try:
            fetcher.dataframe()
        except httpx.HTTPStatusError as error:
            errors.append(error)

    # Each variable is a task that asks the fetcher for the same table.
    tasks = [threading.Thread(target=task) for _ in range(4)]
    for thread in tasks:
        thread.start()
    for _ in tasks:
        assert fetcher._lock.arrivals.acquire(timeout=5)
    all_waiting.set()
    for thread in tasks:
        thread.join(timeout=5)
        assert not thread.is_alive()

    # The fetch ran one retry cycle (3 attempts here), and the tasks that were
    # waiting got its error.
    assert transport.attempts == 3
    assert len(errors) == 4
    assert len({id(error) for error in errors}) == 1


def test_wide_table_fetch_is_tried_again_after_a_failure(wide_dataset, retries_enabled):
    node, wrap = wide_dataset
    # A lazy dataset keeps its fetcher. A failed compute must not stop a later
    # compute from fetching.
    lazy = DaskDatasetClient.read(node)
    wrap(failures=1_000)
    with pytest.raises(httpx.HTTPStatusError):
        lazy.compute()
    wrap(failures=0)
    numpy.testing.assert_array_equal(lazy.compute()["var_3"], numpy.arange(5) + 3)


def test_parent_of_a_node_below_a_key_with_url_characters(client):
    # The path to a node is percent-encoded segment by segment. Unencoded,
    # "#" would start a fragment and "?" a query.
    container = client.create_container("x#y?z")
    child = container.write_array(numpy.arange(3), key="child")
    assert child.parent.item["id"] == "x#y?z"
    node = from_context(client.context, node_path_parts=["x#y?z", "child"])
    numpy.testing.assert_array_equal(node.read(), numpy.arange(3))
