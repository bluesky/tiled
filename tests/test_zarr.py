import math
import string
import warnings

import dask.array
import numpy
import pandas.testing
import pytest
import uvicorn
import zarr
from fsspec.implementations.http import HTTPFileSystem
from httpx2 import ASGITransport, AsyncClient
from starlette.status import (
    HTTP_200_OK,
    HTTP_400_BAD_REQUEST,
    HTTP_401_UNAUTHORIZED,
    HTTP_404_NOT_FOUND,
    HTTP_422_UNPROCESSABLE_CONTENT,
    HTTP_503_SERVICE_UNAVAILABLE,
)

from tiled.adapters.array import ArrayAdapter
from tiled.adapters.dataframe import DataFrameAdapter
from tiled.adapters.mapping import MapAdapter
from tiled.adapters.zarr import ZARR_LIB_V2
from tiled.catalog import in_memory
from tiled.client import Context, from_context
from tiled.config import Authentication
from tiled.server.app import build_app
from tiled.server.zarr import zarr_codec

from .utils import Server

url_prefixes = ["/zarr/v2"] if ZARR_LIB_V2 else ["/zarr/v2", "/zarr/v3"]
pytestmark = pytest.mark.parametrize("prefix", url_prefixes)

rng = numpy.random.default_rng(seed=42)
array_cases = {
    "dtype_b": (numpy.arange(1, 10) % 2).astype("b"),
    "dtype_i": rng.integers(-10, 10, size=10, dtype="i"),
    "dtype_uint8": rng.integers(1, 10, size=10, dtype="uint8"),
    "dtype_uint16": rng.integers(1, 10, size=10, dtype="uint16"),
    "dtype_uint64": rng.integers(1, 10, size=10, dtype="uint64"),
    "dtype_f": rng.random(10, dtype="f"),
    "dtype_c": (rng.random(10) + rng.random(10) * 1j).astype("c8"),
    "dtype_S": numpy.array([letter * 3 for letter in string.ascii_letters], dtype="S3"),
    "dtype_U": numpy.array([letter * 3 for letter in string.ascii_letters], dtype="U3"),
    "dtype_m": numpy.array(
        ["2007-07-13", "2006-01-13", "2010-08-13"], dtype="datetime64"
    )
    - numpy.datetime64("2008-01-01"),
    "dtype_M": numpy.array(
        ["2007-07-13", "2006-01-13", "2010-08-13"], dtype="datetime64"
    ),
    "dtype_struct": numpy.array(
        [("Rex", 9, 81.0), ("Fido", 3, 27.0), ("Spot", 5, 45.0)],
        dtype=[("name", "U10"), ("age", "i4"), ("weight", "f4")],
    ),
    "random_2d": rng.random((10, 10)),
}
# TODO bitfield "t", void "v", and object "O" (which is not supported by default)
scalar_cases = {
    k: numpy.array(v[0], dtype=v.dtype)
    for k, v in array_cases.items()
    if k.startswith("dtype_")
}
for v in scalar_cases.values():
    assert v.shape == ()
# An array in several chunks, the last of which along the first axis is a partial one
array_cases["chunked_2d"] = rng.random((10, 10))
array_chunks = {"chunked_2d": ((4, 4, 2), (5, 5))}
array_tree = MapAdapter(
    {
        k: ArrayAdapter.from_array(v, chunks=array_chunks.get(k))
        for k, v in array_cases.items()
    }
)
scalar_tree = MapAdapter(
    {k: ArrayAdapter.from_array(v) for k, v in scalar_cases.items()}
)

cube_cases = {
    "tiny_cube": rng.random((10, 10, 10)),
    "tiny_hypercube": rng.random((10, 10, 10, 10, 10)),
}
cube_tree = MapAdapter({k: ArrayAdapter.from_array(v) for k, v in cube_cases.items()})
arr_with_inf = numpy.array([0, 1, numpy.nan, -numpy.inf, numpy.inf])
inf_tree = MapAdapter(
    {
        "example": ArrayAdapter.from_array(
            arr_with_inf,
            metadata={"infinity": math.inf, "-infinity": -math.inf, "nan": numpy.nan},
        )
    },
    metadata={"infinity": math.inf, "-infinity": -math.inf, "nan": numpy.nan},
)
arr_with_zero_dim = numpy.array([]).reshape((0, 100, 1, 10))
# Suppress RuntimeWarning: divide by zero encountered in true_divide from dask.array.core.
with warnings.catch_warnings():
    zero_tree = MapAdapter(
        {
            "example": ArrayAdapter.from_array(
                dask.array.from_array(arr_with_zero_dim, chunks=arr_with_zero_dim.shape)
            )
        }
    )
df = pandas.DataFrame(
    {
        "x": rng.random(size=10, dtype="float64"),
        "y": rng.integers(10, size=10, dtype="uint"),
        "z": rng.integers(-10, 10, size=10, dtype="int64"),
    }
)
table_tree = MapAdapter(
    {
        # a dataframe divided into three partitions
        "divided": DataFrameAdapter.from_pandas(df, npartitions=3),
        # a dataframe with just one partition
        "single": DataFrameAdapter.from_pandas(df, npartitions=1),
    }
)
pathological_tree = MapAdapter(
    {
        # an array where the data are behind the recorded structure
        "structure_ahead": ArrayAdapter.from_array(
            numpy.random.rand(3, 2, 4), shape=(5, 2, 4)
        ),
        # an array where the shapes misalign
        "structure_misaligned": ArrayAdapter.from_array(
            numpy.random.rand(4, 3), shape=(4, 5)
        ),
    }
)

tree = MapAdapter(
    {
        "nested": MapAdapter({"array": array_tree, "cube": cube_tree}),
        "inf": inf_tree,
        "scalar": scalar_tree,
        "zero": zero_tree,
        "table": table_tree,
        "random_2d": array_tree["random_2d"],
        "pathological": pathological_tree,
    }
)


def traverse_tree(tree, parent="", result=None):
    result = result or {}
    for key, val in tree.items():
        if isinstance(val, ArrayAdapter):
            result.update({f"{parent}/{key}": "array"})
        elif isinstance(val, DataFrameAdapter):
            result.update({f"{parent}/{key}": "group"})
            for col, _ in val.items():
                result.update({f"{parent}/{key}/{col}": "array"})
        else:
            result.update({f"{parent}/{key}": "group"})
            traverse_tree(val, parent=f"{parent}/{key}", result=result)
    return result


@pytest.fixture(scope="module")
def app():
    app = build_app(tree, authentication=Authentication(single_user_api_key="secret"))
    return app


@pytest.fixture(scope="module")
def server_url(app):
    config = uvicorn.Config(app, host="127.0.0.1", port=0, log_level="info")
    server = Server(config)
    with server.run_in_thread() as url:
        yield url


@pytest.fixture(scope="module")
def fs():
    headers = {"Authorization": "Apikey secret", "Content-Type": "application/json"}
    fs = HTTPFileSystem(
        client_kwargs={"headers": headers}, asynchronous=not ZARR_LIB_V2
    )
    return fs


@pytest.mark.parametrize("path", ["", "/", "/nested", "/table/single"])
@pytest.mark.asyncio
async def test_zarr_group_routes(prefix, path, app):
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": "Apikey secret"},
        follow_redirects=True,
    ) as client:
        response = await client.get(prefix + path)
        assert response.status_code == HTTP_200_OK

        response = await client.get(prefix + path + "/.zarray")
        assert response.status_code == HTTP_404_NOT_FOUND

        response = await client.get(prefix + path + "/.zgroup")
        assert (
            response.status_code == HTTP_200_OK
            if prefix == "/zarr/v2"
            else HTTP_404_NOT_FOUND
        )


@pytest.mark.parametrize("path", ["/nested/cube/tiny_cube", "/table/single/x"])
@pytest.mark.asyncio
async def test_zarr_array_routes(prefix, path, app):
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": "Apikey secret"},
        follow_redirects=True,
    ) as client:
        response = await client.get(prefix + path)
        assert response.status_code == HTTP_200_OK

        response = await client.get(prefix + path + "/.zgroup")
        assert response.status_code == HTTP_404_NOT_FOUND

        if prefix == "/zarr/v2":
            response = await client.get(prefix + path + "/.zarray")
            assert response.status_code == HTTP_200_OK

            ndim = len(response.json().get("shape"))
            indx = ".".join(["0"] * max(ndim, 0))
            response = await client.get(prefix + path + f"/{indx}")
            assert response.status_code == HTTP_200_OK


@pytest.fixture(scope="module", params=["tree", "catalog"])
def block_client(request, app, tmp_path_factory):
    """An HTTP client and the paths of the arrays `chunked_2d` and `zero`, that are
    either served from a tree in memory or stored by a catalog (which can not store
    an array without elements)."""
    if request.param == "tree":
        with Context.from_app(app, api_key="secret") as context:
            yield (
                context.http_client,
                {
                    "chunked_2d": "/nested/array/chunked_2d",
                    "zero": "/zero/example",
                },
            )
        return
    catalog = in_memory(writable_storage=str(tmp_path_factory.mktemp("catalog")))
    with Context.from_app(build_app(catalog)) as context:
        client = from_context(context)
        client.write_array(
            dask.array.from_array(array_cases["chunked_2d"], chunks=(4, 5)),
            key="chunked_2d",
        )
        yield context.http_client, {"chunked_2d": "/chunked_2d"}


@pytest.mark.parametrize(
    "name, block, expected",
    [
        ("chunked_2d", (0, 0), array_cases["chunked_2d"][:4, :5]),
        # The last block is a partial one, padded to the size of a block
        (
            "chunked_2d",
            (2, 1),
            numpy.pad(array_cases["chunked_2d"][8:, 5:], [(0, 2), (0, 0)]),
        ),
        ("chunked_2d", (3, 0), None),
        ("chunked_2d", (0, 2), None),
        ("chunked_2d", (20_000_000, 0), None),
        ("chunked_2d", (20_000_000, 20_000_000), None),
        (
            "zero",
            (0, 0, 0, 0),
            numpy.zeros((1, 100, 1, 10)),
        ),  # an array without elements
        ("zero", (1, 0, 0, 0), None),
    ],
)
def test_zarr_blocks(prefix, block_client, name, block, expected):
    # A block that starts beyond the end of the array is refused. It is not padded to
    # the size of a block, as the last block is: that would allocate memory in
    # proportion to the index requested.
    http_client, paths = block_client
    if name not in paths:
        pytest.skip("The array is not stored by the catalog.")
    if prefix == "/zarr/v2":
        url = f"{prefix}{paths[name]}/{'.'.join(map(str, block))}"
    else:
        url = f"{prefix}{paths[name]}/c/{'/'.join(map(str, block))}"
    response = http_client.get(url)
    if expected is None:
        assert response.status_code == HTTP_400_BAD_REQUEST
        return
    assert response.status_code == HTTP_200_OK
    decoded = numpy.frombuffer(zarr_codec.decode(response.content), dtype="float64")
    assert numpy.array_equal(decoded.reshape(expected.shape), expected)


@pytest.mark.parametrize("path", ["/pathological/structure_ahead"])
@pytest.mark.asyncio
async def test_zarr_structure_ahead_of_data_503(prefix, path, app):
    # Serve an array whose stored structure claims more frames than the
    # underlying data has, mimicking a catalog that is ahead of the file
    # during a streaming append. The read should surface as a retryable
    # HTTP 503, not an opaque 500.
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": "Apikey secret"},
        follow_redirects=True,
    ) as client:
        if prefix == "/zarr/v2":
            response = await client.get(prefix + path + "/0.0.0")
        else:
            response = await client.get(prefix + path + "/c/0/0/0")
        assert response.status_code == HTTP_503_SERVICE_UNAVAILABLE


@pytest.mark.parametrize("path", ["/pathological/structure_misaligned"])
@pytest.mark.asyncio
async def test_zarr_incompatible_structure_returns_422(prefix, path, app):
    # Serve an array whose stored structure is incompatible with the data in a
    # way that retrying cannot fix (trailing dimensions disagree). This is a
    # permanent error, surfaced as HTTP 422.
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": "Apikey secret"},
        follow_redirects=True,
    ) as client:
        if prefix == "/zarr/v2":
            response = await client.get(prefix + path + "/0.0")
        else:
            response = await client.get(prefix + path + "/c/0/0")
        assert response.status_code == HTTP_422_UNPROCESSABLE_CONTENT


@pytest.mark.parametrize(
    "path",
    [
        "",
        "/",
        "/nested",
        "/table/single",
        "/nested/cube/tiny_cube",
        "/table/single/x",
    ],
)
@pytest.mark.asyncio
async def test_authentication(prefix, path, app):
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": "Apikey not-secret"},
        follow_redirects=True,
    ) as client:
        response = await client.get(prefix + path)
        assert response.status_code == HTTP_401_UNAUTHORIZED

        response = await client.get(prefix + path + "/.zarray")
        assert response.status_code == HTTP_401_UNAUTHORIZED

        response = await client.get(prefix + path + "/.zgroup")
        assert response.status_code == HTTP_401_UNAUTHORIZED


@pytest.mark.parametrize(
    "path",
    [
        "",
        "/",
        "/nested",
        "/table/single",
        "/nested/cube/tiny_cube",
        "/table/single/x",
    ],
)
@pytest.mark.parametrize(
    "suffix", ["", "/.zarray", "/.zgroup", "/.zattrs", "/zarr.json", "/0", "/c/0"]
)
@pytest.mark.asyncio
async def test_no_credentials(prefix, path, suffix, app):
    "A request without credentials is refused, as it is under /api/v1."
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        follow_redirects=True,
    ) as client:
        response = await client.get(prefix + path + suffix)
        assert response.status_code == HTTP_401_UNAUTHORIZED


def test_zarr_integration(server_url, fs, prefix):
    url = f"{server_url}{prefix}"
    grp = zarr.open(fs.get_mapper(url), mode="r")

    assert grp.store.fs == fs
    assert set(grp.keys()) == set(tree.keys())
    assert len(set(grp.group_keys())) == 6
    assert len(set(grp.array_keys())) == 1


@pytest.mark.parametrize(
    "suffix, path",
    [
        ("", "random_2d"),
        ("", "nested/array/random_2d"),
        ("nested", "array/random_2d"),
        ("nested/array", "random_2d"),
        ("nested/array/random_2d", ""),
    ],
)
@pytest.mark.parametrize("slash", ["", "/"])
def test_zarr_groups(prefix, path, suffix, slash, server_url, fs):
    expected = array_cases["random_2d"]
    url = f"{server_url}{prefix}/{suffix}{slash}"
    arr = zarr.open(fs.get_mapper(url), mode="r")
    if path:
        arr = arr[path]
    assert numpy.array_equal(arr[...], expected)


# Tiled serves these dtypes, but Zarr warns that their v3 encoding is not yet
# standardized.
ignore_unstable_zarr_dtype = pytest.mark.filterwarnings(
    "ignore:The data type .* does not have a Zarr V3 specification"
)


@ignore_unstable_zarr_dtype
@pytest.mark.parametrize("kind", list(array_cases.keys()))
def test_array_dtypes(kind, prefix, server_url, fs):
    expected = array_cases[kind]
    url = f"{server_url}{prefix}/nested/array"
    grp = zarr.open(fs.get_mapper(url), mode="r")
    actual = grp[kind][...]
    assert numpy.array_equal(actual, expected)


@ignore_unstable_zarr_dtype
@pytest.mark.parametrize("kind", list(scalar_cases))
def test_scalar_dtypes(kind, prefix, server_url, fs):
    expected = scalar_cases[kind]
    url = f"{server_url}{prefix}/scalar"
    grp = zarr.open(fs.get_mapper(url), mode="r")
    actual = grp[kind][...]
    assert numpy.array_equal(actual, expected)


@pytest.mark.parametrize("kind", list(cube_cases))
def test_cube_cases(kind, prefix, server_url, fs):
    expected = cube_cases[kind]
    url = f"{server_url}{prefix}/nested/cube"
    grp = zarr.open(fs.get_mapper(url), mode="r")
    actual = grp[kind][...]
    assert numpy.array_equal(actual, expected)


def test_infinity(prefix, server_url, fs):
    url = f"{server_url}{prefix}/inf/example"
    actual = zarr.open(fs.get_mapper(url), mode="r")[...]
    mask = numpy.isnan(arr_with_inf)
    assert numpy.array_equal(actual[~mask], arr_with_inf[~mask])
    assert numpy.isnan(actual[mask]).all()


def test_shape_with_zero(prefix, server_url, fs):
    url = f"{server_url}{prefix}/zero/example"
    actual = zarr.open(fs.get_mapper(url), mode="r")[...]
    assert numpy.array_equal(actual, arr_with_zero_dim)


def test_dataframe_group(prefix, server_url, fs):
    url = f"{server_url}{prefix}/table"
    grp = zarr.open(fs.get_mapper(url), mode="r")
    assert set(grp.keys()) == set(table_tree.keys())

    for key in grp.keys():
        for col in grp[key].keys():
            actual = grp[key][col][...]
            expected = df[col]
            assert numpy.array_equal(actual, expected)


@pytest.mark.parametrize("key", list(table_tree.keys()))
def test_dataframe_single(key, prefix, server_url, fs):
    url = f"{server_url}{prefix}/table/{key}"
    grp = zarr.open(fs.get_mapper(url), mode="r")

    for col in df.columns:
        actual = grp[col][...]
        expected = df[col]
        assert numpy.array_equal(actual, expected)


@pytest.mark.parametrize("key", list(table_tree.keys()))
def test_dataframe_column(key, prefix, server_url, fs):
    for col in df.columns:
        url = f"{server_url}{prefix}/table/{key}/{col}"
        arr = zarr.open(fs.get_mapper(url), mode="r")
        actual = arr[...]
        expected = df[col]
        assert numpy.array_equal(actual, expected)


def test_writing_not_implemented(prefix, server_url, fs):
    url = f"{server_url}{prefix}/nested/array"

    # with pytest.raises(NotImplementedError):
    #     zarr.open(fs.get_mapper(url), mode="w")

    with pytest.raises(zarr.errors.ReadOnlyError if ZARR_LIB_V2 else ValueError):
        grp = zarr.open(fs.get_mapper(url), mode="r")
        grp["random_2d"][0, 0] = 0.0
