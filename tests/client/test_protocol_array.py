"""Unit tests for the array protocol layer (`tiled.client._protocol.array`).

These tests exercise fetch planners, write-request builders, data-source
builders, and response parsers as plain functions, with no server and no I/O.
"""

import math

import numpy
import pytest

from tiled.client._protocol.array import (
    ArrayReadRecipe,
    array_as_bytes,
    data_source_from_array,
    draft_request_patch_array_full,
    draft_request_read_referenced_array,
    draft_request_write_array_block,
    draft_request_write_array_full,
)
from tiled.ndslice import NDBlock, NDSlice
from tiled.structures.array import ArrayStructure, BuiltinDtype
from tiled.structures.core import StructureFamily, structure_from_json

FULL_LINK = "http://localhost:8000/api/v1/array/full/a/b"
# The server provides the block link with the `block` query parameter as a
# URL template, one positional placeholder per dimension.
BLOCK_LINK = "http://localhost:8000/api/v1/array/block/a/b?block={0},{1}"
OCTET_STREAM_MIMETYPE = "application/octet-stream"


def make_structure(shape=(3, 4), chunks=((2, 1), (2, 2)), dtype="int32"):
    return ArrayStructure(
        data_type=BuiltinDtype.from_numpy_dtype(numpy.dtype(dtype)),
        chunks=chunks,
        shape=shape,
    )


@pytest.mark.parametrize(
    "structure_kwargs, array_slice, expected_shape, expected_params",
    [
        # An empty slice fetches the whole array and adds no `slice` param.
        ({}, NDSlice(), (3, 4), {"expected_shape": "3,4"}),
        # A non-empty slice is expanded over the full shape on the wire.
        (
            {},
            NDSlice(slice(0, 1), slice(0, 2)),
            (1, 2),
            {"expected_shape": "1,2", "slice": "0:1:1,0:2:1"},
        ),
        # Integer indices drop dimensions from the expected shape.
        ({}, NDSlice(0), (4,), {"expected_shape": "4", "slice": "0,0:4:1"}),
        # A 0-dimensional array has an empty shape, sent as "scalar".
        (
            {"shape": (), "chunks": ()},
            NDSlice(),
            (),
            {"expected_shape": "scalar"},
        ),
    ],
    ids=["whole", "slice", "integer-index", "scalar"],
)
def test_for_full_slice_params(
    structure_kwargs, array_slice, expected_shape, expected_params
):
    recipe = ArrayReadRecipe.for_full(
        FULL_LINK, make_structure(**structure_kwargs), array_slice, bytesize_limit=10**9
    )
    (draft,) = recipe.drafts.values()
    assert draft.method == "GET"
    assert draft.url == FULL_LINK
    assert draft.params == expected_params
    assert draft.headers == {"Accept": OCTET_STREAM_MIMETYPE}
    assert draft.content is None
    assert recipe.dtype == numpy.dtype("int32")
    assert recipe.shape == expected_shape


@pytest.mark.parametrize(
    "shape, chunks, array_slice, expected_shape",
    [
        ((0, 3), ((0,), (3,)), NDSlice(), (0, 3)),
        ((3, 4), ((3,), (4,)), NDSlice(slice(2, 2)), (0, 4)),
        ((0, 4), ((0,), (2, 2)), NDSlice(), (0, 4)),
        ((3, 0, 2), ((3,), (0,), (2,)), NDSlice(), (3, 0, 2)),
    ],
)
def test_for_full_zero_dim_short_circuit(shape, chunks, array_slice, expected_shape):
    # An array with a 0-length dimension never contains data, so no request
    # is drafted; the (empty) result is constructed locally.
    structure = make_structure(shape, chunks)
    recipe = ArrayReadRecipe.for_full(
        FULL_LINK, structure, array_slice, bytesize_limit=10**9
    )
    assert recipe.drafts == {}
    assert recipe.shape == expected_shape
    empty = recipe.empty()
    assert empty.shape == expected_shape
    assert empty.dtype == structure.data_type.to_numpy_dtype()


@pytest.mark.parametrize(
    "structure_kwargs, block, block_slice, expected_params, expected_shape",
    [
        # The baked `block` template in the link's query is overridden by
        # the actual block index.
        ({}, NDBlock(0, 1), None, {"block": "0,1", "expected_shape": "2,2"}, (2, 2)),
        # An Ellipsis block expands to slices over the full chunk grid.
        (
            {},
            NDBlock(...),
            None,
            {"block": "0:2:1,0:2:1", "expected_shape": "3,4"},
            (3, 4),
        ),
        # A slice within the block narrows the expected shape.
        (
            {},
            NDBlock(0, 1),
            NDSlice(slice(0, 1), slice(0, 2)),
            {"block": "0,1", "expected_shape": "1,2", "slice": "0:1,0:2"},
            (1, 2),
        ),
        # A 0-dimensional array has one (index-less) block and an empty
        # shape, sent as "scalar".
        (
            {"shape": (), "chunks": ()},
            NDBlock(),
            None,
            {"block": "", "expected_shape": "scalar"},
            (),
        ),
    ],
    ids=["block", "ellipsis", "slice", "scalar"],
)
def test_for_block(
    structure_kwargs, block, block_slice, expected_params, expected_shape
):
    recipe = ArrayReadRecipe.for_block(
        BLOCK_LINK, make_structure(**structure_kwargs), block, block_slice
    )
    ((index, draft),) = recipe.drafts.items()
    assert draft.method == "GET"
    assert draft.url == BLOCK_LINK
    assert draft.params == expected_params
    assert draft.headers == {"Accept": OCTET_STREAM_MIMETYPE}
    assert recipe.shape == expected_shape
    assert recipe.shape_of_draft(index) == expected_shape


def test_for_block_zero_dim_short_circuit():
    block_slice = NDSlice(slice(0, 0))
    recipe = ArrayReadRecipe.for_block(
        BLOCK_LINK, make_structure(), NDBlock(0, 1), block_slice
    )
    assert recipe.drafts == {}
    assert recipe.shape == (0, 2)


def test_for_block_rejects_an_index_into_a_zero_dimensional_block():
    structure = make_structure(shape=(), chunks=())
    recipe = ArrayReadRecipe.for_block(BLOCK_LINK, structure, NDBlock())
    assert recipe.shape == ()
    with pytest.raises(IndexError):
        ArrayReadRecipe.for_block(BLOCK_LINK, structure, NDBlock(), NDSlice(0))


def test_draft_request_read_referenced_array():
    # The URI of an `array-ref` stream message arrives complete; its query
    # is kept, and the bytes are requested raw.
    uri = "http://localhost:8000/api/v1/array/full/a/b?slice=0:2&expected_shape=2"
    draft = draft_request_read_referenced_array(uri)
    assert draft.method == "GET"
    assert draft.url == uri
    assert draft.params == {"slice": ["0:2"], "expected_shape": ["2"]}
    assert draft.headers == {"Accept": OCTET_STREAM_MIMETYPE}


@pytest.mark.parametrize("shape", [(6,), (2, 3), ()])
def test_parse_array_response_round_trip(shape):
    array = numpy.arange(numpy.prod(shape, dtype=int), dtype="int32").reshape(shape)
    parsed = ArrayReadRecipe.parse_response(array.tobytes(), array.dtype, shape)
    assert parsed.shape == shape
    assert numpy.array_equal(parsed, array)


@pytest.mark.parametrize(
    "bytesize_limit, expected_tiling, expected_params",
    [
        # A read below the byte-size limit is one fetch covering the whole
        # (sliced) array, tiled as a single chunk.
        (1000, ((4,),), {(0,): {"expected_shape": "4"}}),
        # A 4-element read with a 2-element size limit splits at the chunk
        # boundary into two fetches.
        (
            16,
            ((2, 2),),
            {
                (0,): {"expected_shape": "2", "slice": "0:2:1"},
                (1,): {"expected_shape": "2", "slice": "2:4:1"},
            },
        ),
    ],
    ids=["single-fetch", "split-along-chunks"],
)
def test_for_full_tiling(bytesize_limit, expected_tiling, expected_params):
    structure = make_structure(shape=(4,), chunks=((2, 2),), dtype="float64")
    recipe = ArrayReadRecipe.for_full(
        FULL_LINK, structure, NDSlice(), bytesize_limit=bytesize_limit
    )
    assert recipe.shape == (4,)
    assert recipe.tiling == expected_tiling
    assert {index: draft.params for index, draft in recipe.drafts.items()} == (
        expected_params
    )
    for (i,) in recipe.drafts:
        assert recipe.shape_of_draft((i,)) == (expected_tiling[0][i],)


@pytest.mark.parametrize(
    "shape, chunks, bytesize_limit, expected_num_tiles",
    [
        ((4, 3), ((2, 2), (3,)), 6 * 4, 2),  # split: one request per two rows
        ((4, 3), ((2, 2), (3,)), 10**9, 1),  # small enough for one request
        ((0, 3), ((0,), (3,)), 10**9, 0),  # zero-size: no requests at all
    ],
)
def test_read_recipe_assemble(shape, chunks, bytesize_limit, expected_num_tiles):
    # Sub-results keyed by tile index are placed at the offsets implied by
    # the recipe tiling. The degenerate tilings need no stitching: a single
    # sub-result is returned as-is (no copy) and a zero-size result is
    # constructed locally from no sub-results.
    structure = make_structure(shape=shape, chunks=chunks, dtype="int32")
    recipe = ArrayReadRecipe.for_full(
        FULL_LINK, structure, NDSlice(), bytesize_limit=bytesize_limit
    )
    expected = numpy.arange(math.prod(shape), dtype="int32").reshape(shape)
    results = {
        index: expected[
            tuple(
                slice(sum(recipe.tiling[dim][:i]), sum(recipe.tiling[dim][: i + 1]))
                for dim, i in enumerate(index)
            )
        ]
        for index in recipe.drafts
    }
    assert len(results) == expected_num_tiles
    assembled = recipe.assemble(results)
    numpy.testing.assert_array_equal(assembled, expected)
    assert assembled.dtype == expected.dtype
    if expected_num_tiles == 1:
        (sub_result,) = results.values()
        assert assembled is sub_result


# One block of six float64 elements, for builders that check the data's fit.
SINGLE_BLOCK_STRUCTURE = make_structure(
    shape=(2, 3), chunks=((2,), (3,)), dtype="float64"
)
SQUARE_BLOCKS_STRUCTURE = make_structure(
    shape=(4, 4), chunks=((2, 2), (2, 2)), dtype="float64"
)


def test_draft_request_write_array_full():
    array = numpy.arange(6, dtype="float64").reshape(2, 3)
    draft = draft_request_write_array_full(FULL_LINK, SINGLE_BLOCK_STRUCTURE, array)
    assert draft.method == "PUT"
    assert draft.url == FULL_LINK
    assert draft.params == {}
    assert draft.headers == {"Content-Type": OCTET_STREAM_MIMETYPE}
    assert draft.content == array.tobytes()


@pytest.mark.parametrize(
    "build",
    [
        lambda array, persist: draft_request_write_array_full(
            FULL_LINK, SINGLE_BLOCK_STRUCTURE, array, persist=persist
        ),
        lambda array, persist: draft_request_write_array_block(
            BLOCK_LINK, SINGLE_BLOCK_STRUCTURE, (0, 0), array, persist=persist
        ),
        lambda array, persist: draft_request_patch_array_full(
            FULL_LINK, SINGLE_BLOCK_STRUCTURE, array, offset=0, persist=persist
        ),
    ],
    ids=["write", "write_block", "patch"],
)
def test_persist_param_only_when_non_default(build):
    array = numpy.arange(6, dtype="float64").reshape(2, 3)
    assert "persist" not in build(array, True).params
    assert build(array, False).params["persist"] is False


@pytest.mark.parametrize(
    "data, expected",
    [
        # A list of integers is cast within its kind to the array's dtype.
        ([0, 1, 2, 3], numpy.arange(4, dtype="float64")),
        (numpy.arange(4, dtype="float32"), numpy.arange(4, dtype="float64")),
        # Any shape with the right number of elements is sent in C order.
        (numpy.arange(4.0).reshape(2, 2).T, numpy.array([0.0, 2.0, 1.0, 3.0])),
    ],
    ids=["ints", "float32", "non-contiguous"],
)
def test_array_as_bytes_casts_within_kind(data, expected):
    assert array_as_bytes(data, "float64", (4,)) == expected.tobytes()


@pytest.mark.parametrize(
    "data, message",
    [
        (numpy.array(["a", "b", "c", "d"]), "dtype"),
        (numpy.ones(3), "elements"),
        (numpy.ones((2, 3)), "elements"),
    ],
    ids=["strings", "too-few", "too-many"],
)
def test_array_as_bytes_rejects_data_that_does_not_fit(data, message):
    with pytest.raises(ValueError, match=message):
        array_as_bytes(data, "float64", (4,))


@pytest.mark.parametrize(
    "block, array, slice_, expected_params",
    [
        # The block index fills the URL template and is folded back into params.
        ((1, 0), numpy.ones((2, 2)), ..., {"block": ["1,0"]}),
        # A slice within the block narrows the shape that the data must fit.
        (
            (0, 0),
            numpy.ones((2,)),
            (slice(0, 2), 1),
            {"block": ["0,0"], "slice": ":2,1"},
        ),
    ],
    ids=["block", "slice-within-block"],
)
def test_draft_request_write_array_block(block, array, slice_, expected_params):
    draft = draft_request_write_array_block(
        BLOCK_LINK, SQUARE_BLOCKS_STRUCTURE, block, array, slice=slice_
    )
    assert draft.method == "PUT"
    assert draft.url == BLOCK_LINK.format(*block)
    assert draft.params == expected_params
    assert draft.headers == {"Content-Type": OCTET_STREAM_MIMETYPE}
    assert draft.content == array.tobytes()


def test_draft_request_write_array_block_checks_the_block_shape():
    with pytest.raises(ValueError, match="elements"):
        draft_request_write_array_block(
            BLOCK_LINK, SQUARE_BLOCKS_STRUCTURE, (0, 0), numpy.ones((3, 3))
        )


@pytest.mark.parametrize(
    "array, offset, extend, expected_params",
    [
        (
            numpy.zeros((1, 2, 2)),
            (3,),
            True,
            {"offset": "3", "shape": "1,2,2", "extend": True},
        ),
        # An integer offset is sent like its 1-tuple form.
        (numpy.zeros((2,)), 3, False, {"offset": "3", "shape": "2", "extend": False}),
        # An array that is not C-contiguous is sent in C order.
        (
            numpy.arange(6.0).reshape(2, 3).T,
            (0, 0),
            False,
            {"offset": "0,0", "shape": "3,2", "extend": False},
        ),
    ],
    ids=["extend", "integer-offset", "non-contiguous"],
)
def test_draft_request_patch_array_full(array, offset, extend, expected_params):
    draft = draft_request_patch_array_full(
        FULL_LINK, SINGLE_BLOCK_STRUCTURE, array, offset=offset, extend=extend
    )
    assert draft.method == "PATCH"
    assert draft.url == FULL_LINK
    assert draft.params == expected_params
    assert draft.headers == {"Content-Type": OCTET_STREAM_MIMETYPE}
    assert draft.content == numpy.ascontiguousarray(array).tobytes()


def test_draft_request_patch_array_full_checks_the_dtype():
    with pytest.raises(ValueError, match="dtype"):
        draft_request_patch_array_full(
            FULL_LINK, SINGLE_BLOCK_STRUCTURE, numpy.ones(2, dtype="int32"), offset=0
        )


def test_patch_response_parses_into_the_updated_structure():
    body = {
        "data_type": {
            "endianness": "little",
            "kind": "f",
            "itemsize": 8,
            "dt_units": None,
        },
        "chunks": [[3, 1], [2, 2]],
        "shape": [4, 4],
        "dims": None,
        "resizable": False,
    }
    structure = structure_from_json(StructureFamily.array, body)
    assert isinstance(structure, ArrayStructure)
    assert structure.shape == (4, 4)
    assert structure.chunks == ((3, 1), (2, 2))
    assert structure.data_type.to_numpy_dtype() == numpy.dtype("float64")


# Data source submitted when creating an array node


def test_data_source_from_array():
    data_source = data_source_from_array(
        numpy.arange(10, dtype="float64"), ["x"], 100_000_000
    )
    assert data_source.structure_family == StructureFamily.array
    structure = data_source.structure
    assert structure.shape == (10,)
    assert structure.chunks == ((10,),)  # small: a single chunk
    assert structure.dims == ["x"]
    assert structure.data_type.to_numpy_dtype() == numpy.dtype("float64")


def test_data_source_from_array_splits_large_upload():
    # Chunks are chosen such that each chunk is not too large to upload.
    data_source = data_source_from_array(
        numpy.zeros(1000, dtype="float64"), None, max_chunk_bytes=800
    )
    (axis_chunks,) = data_source.structure.chunks
    assert len(axis_chunks) > 1
    assert sum(axis_chunks) == 1000
    assert max(axis_chunks) * 8 <= 800


def test_data_source_from_array_respects_existing_chunks():
    import dask.array

    array = dask.array.zeros(4, dtype="uint8", chunks=(2,))
    data_source = data_source_from_array(array, None, 100_000_000)
    assert data_source.structure.chunks == ((2, 2),)
