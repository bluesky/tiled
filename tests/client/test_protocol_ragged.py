"""Unit tests for the ragged protocol layer (`tiled.client._protocol.ragged`).

These tests exercise read recipes, write-request builders, data-source
builders, response parsers, and the translation of patch conflicts as plain
functions, with no server and no I/O.
"""

import httpx2 as httpx
import meteorjson as orjson
import pytest
import ragged

from tiled.client._protocol.ragged import (
    RaggedReadRecipe,
    data_source_from_ragged,
    draft_request_patch_ragged_full,
    draft_request_write_ragged_block,
    draft_request_write_ragged_full,
)
from tiled.client.utils import patch_conflict_exception
from tiled.structures.core import StructureFamily, structure_from_json
from tiled.structures.ragged import RaggedStructure, make_ragged_array
from tiled.utils import Conflicts

FULL_LINK = "http://localhost:8000/api/v1/ragged/full/a/b"
# The server provides the block link with the `block` query parameter as a
# URL template.
BLOCK_LINK = "http://localhost:8000/api/v1/ragged/block/a/b?block={0}"
ZIP_MIMETYPE = "application/zip"
JSON_MIMETYPE = "application/json"


def make_array(data=((1.0, 2.0), (3.0,))):
    return make_ragged_array([list(row) for row in data])


def make_structure(array=None):
    return RaggedStructure.from_array(array if array is not None else make_array())


@pytest.mark.parametrize(
    "array_slice, expected_params, scalar, accept",
    [
        # A non-scalar read negotiates zipped buffers ...
        (None, {}, False, ZIP_MIMETYPE),
        ((slice(0, 1),), {"slice": ":1"}, False, ZIP_MIMETYPE),
        # ... while a slice selecting a single element negotiates JSON.
        ((0, 1), {"slice": "0,1"}, True, JSON_MIMETYPE),
    ],
    ids=["full", "slice", "scalar"],
)
def test_for_full(array_slice, expected_params, scalar, accept):
    recipe = RaggedReadRecipe.for_full(FULL_LINK, make_structure(), array_slice)
    assert recipe.draft.method == "GET"
    assert recipe.draft.url == FULL_LINK
    assert recipe.draft.params == expected_params
    assert recipe.draft.headers == {"Accept": accept}
    assert recipe.draft.content is None
    assert recipe.scalar is scalar


def test_parse_zipped_round_trip():
    array = make_array()
    structure = make_structure(array)
    recipe = RaggedReadRecipe.for_full(FULL_LINK, structure)
    # A write body and a read response use the same zipped-buffers encoding.
    body = draft_request_write_ragged_full(FULL_LINK, array, persist=True).content
    parsed = recipe.parse_response(body)
    assert isinstance(parsed, ragged.array)
    assert parsed.tolist() == array.tolist()


def test_parse_scalar_json():
    recipe = RaggedReadRecipe.for_full(FULL_LINK, make_structure(), (0, 1))
    parsed = recipe.parse_response(orjson.dumps(3.5))
    assert isinstance(parsed, ragged.array)
    assert parsed.ndim == 0
    assert float(parsed) == 3.5


# A ragged array may be given in canonical form or as a list of lists.
ARRAY_FORMS = pytest.mark.parametrize(
    "as_list", [False, True], ids=["ragged-array", "list-of-lists"]
)


def parse_body(draft, array):
    "Decode a request body, which uses the same encoding as a read response."
    recipe = RaggedReadRecipe.for_full(FULL_LINK, make_structure(array))
    return recipe.parse_response(draft.content).tolist()


@ARRAY_FORMS
def test_draft_request_write_ragged_full(as_list):
    array = make_array()
    draft = draft_request_write_ragged_full(
        FULL_LINK, array.tolist() if as_list else array
    )
    assert draft.method == "PUT"
    assert draft.url == FULL_LINK
    assert draft.params == {}
    assert draft.headers == {"Content-Type": ZIP_MIMETYPE}
    assert parse_body(draft, array) == array.tolist()


@ARRAY_FORMS
@pytest.mark.parametrize(
    "block",
    # An integer block index and its 1-tuple form are sent identically.
    [0, (0,)],
)
def test_draft_request_write_ragged_block(block, as_list):
    array = make_array()
    draft = draft_request_write_ragged_block(
        BLOCK_LINK, block, array.tolist() if as_list else array
    )
    assert draft.method == "PUT"
    # The URL template is left as-is; the explicit `block` parameter
    # overrides the baked template in the link's query.
    assert draft.url == BLOCK_LINK
    assert draft.params == {"block": "0"}
    assert draft.headers == {"Content-Type": ZIP_MIMETYPE}
    assert parse_body(draft, array) == array.tolist()


@pytest.mark.parametrize(
    "build",
    [
        lambda array, persist: draft_request_write_ragged_full(
            FULL_LINK, array, persist=persist
        ),
        lambda array, persist: draft_request_write_ragged_block(
            BLOCK_LINK, (0,), array, persist=persist
        ),
    ],
    ids=["write", "write_block"],
)
def test_persist_param_only_when_non_default(build):
    array = make_array()
    assert "persist" not in build(array, True).params
    assert build(array, False).params["persist"] is False


@ARRAY_FORMS
@pytest.mark.parametrize("offset", [2, (2,)], ids=["integer-offset", "tuple-offset"])
def test_draft_request_patch_ragged_full(offset, as_list):
    # Two rows are appended to an array of two rows.
    array = make_array([[4.0], [5.0, 6.0]])
    draft = draft_request_patch_ragged_full(
        FULL_LINK,
        make_structure(),
        array.tolist() if as_list else array,
        offset=offset,
        extend=True,
    )
    assert draft.method == "PATCH"
    assert draft.url == FULL_LINK
    # `shape` carries only the leading dimension.
    assert draft.params == {"shape": "2", "offset": "2", "extend": True}
    assert draft.headers == {"Content-Type": ZIP_MIMETYPE}
    assert parse_body(draft, array) == array.tolist()


@pytest.mark.parametrize(
    "array, kwargs, expected_error",
    [
        # Only appending to the end, persistently, is supported.
        ([[4.0]], {"offset": 2, "extend": False}, NotImplementedError),
        ([[4.0]], {"offset": 2, "extend": True, "persist": False}, NotImplementedError),
        ([[4.0]], {"offset": 1, "extend": True}, NotImplementedError),
        # The data must have the dtype of the array.
        ([[4]], {"offset": 2, "extend": True}, ValueError),
    ],
    ids=["no-extend", "no-persist", "not-at-the-end", "dtype"],
)
def test_draft_request_patch_ragged_full_rejects(array, kwargs, expected_error):
    with pytest.raises(expected_error):
        draft_request_patch_ragged_full(FULL_LINK, make_structure(), array, **kwargs)


@pytest.mark.parametrize(
    "status_code, body, expected_type, expected_message",
    [
        # A 409 and a 400 map to different exception types. The server's
        # detail message is surfaced as-is.
        (
            httpx.codes.CONFLICT,
            {"detail": "Set extend=true to extend array dimension."},
            Conflicts,
            "Set extend=true to extend array dimension.",
        ),
        (
            httpx.codes.BAD_REQUEST,
            {"detail": "Set extend=true to extend array dimension."},
            ValueError,
            "Set extend=true to extend array dimension.",
        ),
        # A response without a detail gets a generic message.
        (httpx.codes.BAD_REQUEST, {}, ValueError, "Array parameters conflict."),
    ],
    ids=["conflict", "bad-request", "no-detail"],
)
def test_patch_conflict_exception(status_code, body, expected_type, expected_message):
    exc = patch_conflict_exception(status_code, body)
    assert isinstance(exc, expected_type)
    assert str(exc) == expected_message


def test_patch_response_parses_into_the_updated_structure():
    body = {
        "data_type": {
            "endianness": "little",
            "kind": "f",
            "itemsize": 8,
            "dt_units": None,
        },
        "shape": [3, None],
        "size": 5,
        "chunks": [[3], None],
        "dims": None,
        "resizable": False,
    }
    structure = structure_from_json(StructureFamily.ragged, body)
    assert isinstance(structure, RaggedStructure)
    assert structure.shape == (3, None)
    assert structure.chunks == ((3,), None)
    assert structure.size == 5


# Data source submitted when creating a ragged node


def test_data_source_from_ragged():
    array = make_ragged_array([[1.0, 2.0], [3.0]])
    data_source = data_source_from_ragged(array, None, 100_000_000)
    assert data_source.structure_family == StructureFamily.ragged
    assert data_source.mimetype == "application/x-ragged+sql"
    assert data_source.structure == RaggedStructure.from_array(
        array, chunks=((2,), None), dims=None
    )
