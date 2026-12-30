"""Write/read round trips run identically through the sync and async clients.

Each test body is written once and parametrized over the two client
flavors. The `call` fixture awaits the result of an async client's method,
so the same lines drive `Container.write_array(...)` and
`await AsyncContainer.write_array(...)` alike. Where the APIs
deliberately diverge (`len(c)` vs `await c.len()`, iteration), small
helpers below bridge the difference.

The two flavors connect to separate servers (see conftest), so a key only
has to be unique within this module.
"""

import dataclasses
import inspect

import numpy
import pandas
import pandas.testing
import pytest

from tiled.queries import Key
from tiled.structures.data_source import DataSource
from tiled.structures.table import TableStructure
from tiled.utils import Conflicts

# The app fixture is shared per module, so every test must use the
# module-scoped event loop (see conftest).
pytestmark = pytest.mark.asyncio(loop_scope="module")

rng = numpy.random.default_rng(42)

FLAVORS = ["sync", "aio"]


async def to_list(iterable):
    "Collect a sync iterable or an async iterator into a list."
    if hasattr(iterable, "__aiter__"):
        return [item async for item in iterable]
    return list(iterable)


async def length_of(container):
    "The number of entries: `len(c)` for sync, `await c.len()` for async."
    if hasattr(container, "len"):
        return await container.len()
    return len(container)


@pytest.fixture(params=FLAVORS)
def flavor(request):
    return request.param


@pytest.fixture
def client(flavor, request):
    # Only the client of this flavor is set up.
    return request.getfixturevalue({"sync": "sync_client", "aio": "aclient"}[flavor])


@pytest.fixture
def call(flavor):
    """Call a method of either client and return its result.

    A method that does I/O is a coroutine function in the async client and a
    plain function in the sync client. The check below fails if a method of
    the async client blocks instead of returning an awaitable.
    """

    async def call(fn, /, *args, **kwargs):
        result = fn(*args, **kwargs)
        assert inspect.isawaitable(result) == (flavor == "aio")
        if inspect.isawaitable(result):
            result = await result
        return result

    return call


async def test_round_trip_array(client, call):
    expected = rng.random((3, 4))
    node = await call(client.write_array, expected, key="arr", metadata={"n": 1})
    numpy.testing.assert_array_equal(await call(node.read), expected)
    numpy.testing.assert_array_equal(
        await call(node.read, numpy.s_[1:, :2]), expected[1:, :2]
    )
    assert node.metadata["n"] == 1
    assert node.shape == (3, 4)
    assert node.dtype == expected.dtype
    assert len(node) == 3  # like numpy, the size of the zeroth axis
    # Overwrite, and read back through a fresh lookup.
    await call(node.write, expected + 1)
    again = await call(client.get, "arr")
    numpy.testing.assert_array_equal(await call(again.read), expected + 1)
    # Without a key, a unique one is generated client-side.
    anonymous = await call(client.write_array, expected)
    assert anonymous.item["id"]
    numpy.testing.assert_array_equal(await call(anonymous.read), expected)
    # Array-likes that are not numpy arrays are coerced.
    coerced = await call(client.write_array, [1, 2, 3], key="coerced")
    numpy.testing.assert_array_equal(await call(coerced.read), [1, 2, 3])
    # Delete the node.
    await call(again.delete, external_only=False)
    assert await call(client.get, "arr") is None


async def test_round_trip_array_patch(client, call):
    node = await call(client.write_array, numpy.ones((2, 2)), key="patched")
    # Extend via patch; the cached structure is updated.
    await call(node.patch, numpy.full((1, 2), 2.0), offset=(2,), extend=True)
    assert node.shape == (3, 2)
    numpy.testing.assert_array_equal((await call(node.read))[2], [2.0, 2.0])
    # Patching beyond the extent without extend=True raises Conflicts
    # (which subclasses ValueError).
    with pytest.raises(Conflicts):
        await call(node.patch, numpy.full((1, 2), 3.0), offset=(5,))
    # A dtype mismatch is rejected client-side.
    with pytest.raises(ValueError, match="dtype"):
        await call(
            node.patch, numpy.ones((1, 2), dtype="int32"), offset=(3,), extend=True
        )


async def test_round_trip_table(client, call):
    expected = pandas.DataFrame({"a": [1, 2, 3], "b": [4.0, 5.0, 6.0]})
    node = await call(client.write_table, expected, key="table")
    pandas.testing.assert_frame_equal(await call(node.read), expected)
    pandas.testing.assert_frame_equal(await call(node.read_partition, 0), expected)
    pandas.testing.assert_frame_equal(await call(node.read, ["a"]), expected[["a"]])
    assert list(node.columns) == ["a", "b"]
    assert await to_list(node) == ["a", "b"]
    with pytest.raises(IndexError):
        await call(node.read_partition, 99)
    # The partition comes first; the data in its place is rejected.
    with pytest.raises(TypeError, match=r"\(partition, dataframe\)"):
        await call(node.write_partition, expected, 0)

    # A table of two partitions, written one by one and read as a whole.
    structure = dataclasses.replace(TableStructure.from_pandas(expected), npartitions=2)
    data_source = DataSource(structure=structure, structure_family="table")
    partitioned = await call(client.new, "table", [data_source], key="partitioned")
    await call(partitioned.write_partition, 0, expected.iloc[:2])
    await call(partitioned.write_partition, 1, expected.iloc[2:])
    pandas.testing.assert_frame_equal(await call(partitioned.read), expected)
    pandas.testing.assert_frame_equal(
        await call(partitioned.read_partition, 1), expected.iloc[2:]
    )


async def test_round_trip_appendable_table(client, call):
    import pyarrow

    expected = pyarrow.Table.from_pydict({"a": [1, 2, 3], "b": [4.0, 5.0, 6.0]})
    node = await call(client.create_appendable_table, expected.schema, key="appendable")
    await call(node.append_partition, 0, expected)
    await call(node.append_partition, 0, expected)
    # The table has one partition, so only index 0 exists.
    for partition in (1, -1):
        with pytest.raises(ValueError, match="out of range"):
            await call(node.append_partition, partition, expected)
    actual = await call(node.read)
    assert len(actual) == 2 * expected.num_rows
    pandas.testing.assert_frame_equal(
        actual.reset_index(drop=True),
        pyarrow.concat_tables([expected, expected]).to_pandas(),
        check_dtype=False,
    )


async def test_round_trip_sparse(client, call):
    import sparse

    coo = sparse.COO(
        coords=numpy.array([[2, 5]]), data=numpy.array([1.3, 7.5]), shape=(10,)
    )
    node = await call(
        client.write_sparse,
        coords=coo.coords,
        data=coo.data,
        shape=coo.shape,
        key="sparse",
    )
    actual = await call(node.read)
    numpy.testing.assert_array_equal(actual.todense(), coo.todense())
    numpy.testing.assert_array_equal(await call(node.todense), coo.todense())
    assert node.shape == (10,)


async def test_round_trip_awkward(client, call):
    import awkward

    expected = awkward.Array([[1, 2, 3], [], [4, 5]])
    node = await call(client.write_awkward, expected, key="awkward")
    actual = await call(node.read)
    assert actual.tolist() == expected.tolist()
    sliced = await call(node.read, numpy.s_[0])
    assert sliced.tolist() == [1, 2, 3]


@pytest.mark.parametrize("max_partition_bytes", [None, 64])
async def test_round_trip_ragged(client, call, max_partition_bytes):
    # With a tiny max_partition_bytes the upload is split into blocks,
    # which both clients write one after another.
    expected = [[1.0, 2.0], [3.0], [4.0, 5.0, 6.0], [7.0]]
    key = f"ragged-{max_partition_bytes}"
    node = await call(
        client.write_ragged,
        expected,
        key=key,
        max_partition_bytes=max_partition_bytes,
    )
    assert (await call(node.read)).tolist() == expected
    # Append via patch; the cached structure (shape) is updated.
    await call(node.patch, [[8.0, 9.0]], offset=(4,), extend=True)
    assert (await call(node.read)).tolist() == expected + [[8.0, 9.0]]
    assert node.shape[0] == 5


async def test_round_trip_container(client, call):
    parent = await call(client.create_container, "cont", metadata={"title": "parent"})
    assert parent.item["id"] == "cont"
    assert dict(parent.metadata) == {"title": "parent"}
    await call(parent.write_array, numpy.arange(2), key="r", metadata={"color": "red"})
    await call(parent.write_array, numpy.arange(3), key="b", metadata={"color": "blue"})
    assert await length_of(parent) == 2
    assert await to_list(parent.keys()) == ["r", "b"]

    # Metadata mutation. The change is persistent, not only local.
    await call(parent.update_metadata, {"title": "updated", "count": 3})
    assert parent.metadata["title"] == "updated"
    await call(parent.refresh)
    assert dict(parent.metadata) == {"title": "updated", "count": 3}
    await call(parent.replace_metadata, {"only": "this"})
    await call(parent.refresh)
    assert dict(parent.metadata) == {"only": "this"}

    # search() and sort()
    reds = parent.search(Key("color") == "red")
    assert await length_of(reds) == 1
    assert await to_list(reds.keys()) == ["r"]
    by_color = parent.sort(("color", 1))
    assert await to_list(by_color.keys()) == ["b", "r"]
    by_color_desc = parent.sort(("color", -1))
    assert await to_list(by_color_desc.keys()) == ["r", "b"]

    # distinct()
    distinct = await call(parent.distinct, "color", counts=True)
    colors = {entry["value"]: entry["count"] for entry in distinct["metadata"]["color"]}
    assert colors == {"red": 1, "blue": 1}

    # delete_contents()
    await call(parent.delete_contents, "r", external_only=False)
    assert await to_list(parent.keys()) == ["b"]


async def test_round_trip_search_deep(client, call):
    parent = await call(client.create_container, "deep")
    inner = await call(parent.create_container, "inner")
    await call(inner.write_array, numpy.arange(3), key="target", metadata={"tag": "x"})
    await call(
        parent.write_array, numpy.arange(2), key="shallow", metadata={"tag": "x"}
    )
    results = parent.search_deep(Key("tag") == "x")
    assert await length_of(results) == 2
    keys = await to_list(results.keys())
    assert set(keys) == {("inner", "target"), ("shallow",)}
    assert await to_list(results) == keys
    values = await to_list(results.values())
    assert {value.item["id"] for value in values} == {"target", "shallow"}
    # Values are live clients; keys are relative to the searched node, and
    # may be given as a path.
    for key in [("inner", "target"), "inner/target"]:
        found = await call(results.get, key)
        numpy.testing.assert_array_equal(await call(found.read), numpy.arange(3))
    assert await call(results.get, ("no", "such", "key")) is None
    # Narrower search: limit the depth.
    shallow_only = parent.search_deep(Key("tag") == "x", max_depth=1)
    assert await to_list(shallow_only.keys()) == [("shallow",)]
    # At least one query is required.
    with pytest.raises(TypeError):
        parent.search_deep()
