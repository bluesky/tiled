"""Client-side semantics of the synchronous client, checked against a server.

The protocol unit tests (`test_protocol*.py`) pin down what each request
looks like. These tests check what the client makes of the responses:
sorting and lookup under queries, the local item after a metadata change,
derived links, guards on writes, and retries of the wide-table fetch.
"""

import io
import json
import threading
import time

import httpx2 as httpx
import numpy
import pyarrow
import pytest
import xarray

from tiled.catalog import in_memory
from tiled.client import Context, from_context
from tiled.client._protocol.request import RequestDraft
from tiled.client.xarray import (
    DaskDatasetClient,
    _WideTableFetcher,
    write_xarray_dataset,
)
from tiled.queries import KeyLookup
from tiled.server.app import build_app
from tiled.structures.core import Spec
from tiled.utils import ensure_uri
from tiled.validation_registration import ValidationRegistry


def lower_case_keys(spec, metadata, entry, structure_family, structure):
    "A validator that modifies the metadata: it lower-cases the top-level keys."
    lowered = {key.lower(): value for key, value in metadata.items()}
    if lowered != metadata:
        return lowered


def build_test_app(tmp_path):
    validation_registry = ValidationRegistry()
    validation_registry.register(Spec("lowercase"), lower_case_keys)
    catalog = in_memory(
        # In-memory catalogs share one database unless each is named.
        named_memory=tmp_path.name,
        writable_storage=[
            ensure_uri(tmp_path / "data"),
            f"duckdb:///{tmp_path / 'data.duckdb'}",
        ],
    )
    return build_app(catalog, validation_registry=validation_registry)


@pytest.fixture(scope="module")
def client(tmp_path_factory):
    "A client of one server shared by the module. Tests write under their own keys."
    app = build_test_app(tmp_path_factory.mktemp("client_semantics"))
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


def test_patch_with_a_stale_local_item_takes_the_validated_metadata(client):
    container = client.create_container("stale")
    node = container.create_container("x", specs=["lowercase"], metadata={"a": 1})
    stale = container["x"]
    node.update_metadata({"added_elsewhere": 1})

    # The patch applies to the stored metadata, not to the stale local copy.
    # The validator modifies the result, so the server returns it.
    stale.patch_metadata(
        metadata_patch=[
            {"op": "remove", "path": "/added_elsewhere"},
            {"op": "add", "path": "/NEW", "value": 1},
        ]
    )
    assert stale.metadata == {"a": 1, "new": 1}
    assert container["x"].metadata == {"a": 1, "new": 1}


def test_specs_only_patch_takes_the_validated_metadata(client):
    container = client.create_container("specs_only")
    node = container.create_container("x", metadata={"Camel": 1})

    # Adding the spec runs its validator, which rewrites the metadata.
    node.patch_metadata(specs_patch=[{"op": "add", "path": "/0", "value": "lowercase"}])
    assert node.metadata == {"camel": 1}
    assert node.specs == [Spec("lowercase")]
    assert container["x"].metadata == {"camel": 1}


def test_update_metadata_accepts_spec_instances(client):
    container = client.create_container("spec_instances")
    node = container.create_container("x")

    node.update_metadata(specs=[Spec("lowercase", version="1")])
    # The local item holds the spec in its JSON form, like a fetched one.
    assert node.specs == [Spec("lowercase", version="1")]
    assert container["x"].specs == [Spec("lowercase", version="1")]


def test_derived_links_on_a_host_named_metadata(tmp_path):
    # Sibling endpoints are derived from a node's `.../metadata/...` link.
    # Only the route may be rewritten, not a host that starts with the word.
    app = build_test_app(tmp_path)
    with Context.from_app(app, uri="http://metadata.example.org/api/v1") as context:
        client = from_context(context)
        node = client.create_container("x", metadata={"color": "red"})
        node.update_metadata({"color": "blue"})

        assert len(node.metadata_revisions) == 1
        assert node.metadata_revisions[0]["attributes"]["metadata"] == {"color": "red"}
        distinct = client.distinct("color")
        assert [entry["value"] for entry in distinct["metadata"]["color"]] == ["blue"]


def test_append_partition_checks_the_partition_index(client):
    schema = pyarrow.schema([("x", pyarrow.int64())])
    table = client.create_appendable_table(schema, key="append_guard")
    rows = pyarrow.Table.from_pydict({"x": [1, 2, 3]})

    # The table has one partition, so only index 0 exists.
    for partition in (1, -1):
        with pytest.raises(ValueError, match="out of range"):
            table.append_partition(partition, rows)
    table.append_partition(0, rows)
    assert len(table.read()) == 3


def test_ragged_write_block_accepts_lists(client):
    data = [[1.0, 2.0], [3.0]]
    node = client.write_ragged(data, key="ragged_block")
    # A list of lists is normalized, as in the full write.
    node.write_block(data, 0)
    assert node.read().tolist() == data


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


def test_export_falls_back_to_post_for_a_long_field_selection(client, monkeypatch):
    container = client.create_container("export")
    keys = [f"array_{i}" for i in range(5)]
    for key in keys:
        container.write_array(numpy.arange(2), key=key)
    requests = []
    hooks = client.context.http_client.event_hooks["request"]
    hooks.append(requests.append)
    try:
        exported = {}
        for name, limit in {"GET": 10_000, "POST": 10}.items():
            monkeypatch.setattr(RequestDraft, "URL_CHARACTER_LIMIT", limit)
            requests.clear()
            buffer = io.BytesIO()
            container.export(buffer, fields=keys[:3], format="application/json")
            (request,) = requests
            assert request.method == name
            exported[name] = sorted(json.loads(buffer.getvalue())["contents"])
    finally:
        hooks.remove(requests.append)
    # The POST selects the same fields as the GET.
    assert exported["POST"] == exported["GET"] == keys[:3]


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


class CountingLock:
    "A lock that counts how many callers have reached it, waiting ones included."

    def __init__(self):
        self._lock = threading.Lock()
        self.arrivals = 0

    def __enter__(self):
        self.arrivals += 1
        self._lock.acquire()

    def __exit__(self, *exc_info):
        self._lock.release()


def test_wide_table_fetch_fails_once_for_waiting_tasks(wide_dataset, retries_enabled):
    node, wrap = wide_dataset
    transport = wrap(failures=1_000)
    fetcher = _WideTableFetcher(node.context, node.item["links"]["full"])
    fetcher.variables.append("var_0")
    fetcher._lock = CountingLock()
    # Hold the first request until every task has reached the lock.
    all_waiting = threading.Event()
    real_handle_request = transport.handle_request

    def handle_request(request):
        all_waiting.wait(timeout=5)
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
    while fetcher._lock.arrivals < len(tasks):
        time.sleep(0.01)
    all_waiting.set()
    for thread in tasks:
        thread.join(timeout=5)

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
