"""Unit tests for the node protocol layer (`tiled.client._protocol.node`).

These tests exercise the node-operation request builders, the create
recipe, response parsers/mergers, and the create-failure predicates as
plain functions and dataclasses, with no server and no I/O.
"""

import uuid
from copy import deepcopy
from dataclasses import asdict

import httpx2 as httpx
import meteorjson as orjson
import numpy
import pytest

from tiled.client._protocol.node import (
    CreateNodeRecipe,
    build_metadata_patches,
    draft_request_close_stream,
    draft_request_delete_node,
    draft_request_lookup_node,
    draft_request_patch_metadata,
    draft_request_read_asset_manifest,
    draft_request_refresh_node,
    draft_request_replace_metadata,
    merge_mutated_attributes,
)
from tiled.client._protocol.request import RetryPolicy
from tiled.client.metadata_update import DELETE_KEY
from tiled.client.utils import (
    ClientError,
    apply_patch,
    collapse_key_segments,
    normalize_specs_patch,
)
from tiled.structures.array import ArrayStructure, BuiltinDtype
from tiled.structures.core import Spec, StructureFamily
from tiled.structures.data_source import Asset, DataSource
from tiled.utils import patch_mimetypes

from ..utils import http_status_error as _http_status_error

SELF_LINK = "http://localhost:8000/api/v1/metadata/a/b"
MSGPACK_MIMETYPE = "application/x-msgpack"
JSON_MIMETYPE = "application/json"


@pytest.mark.parametrize(
    "include_data_sources, expected_params",
    [(False, {}), (True, {"include_data_sources": True})],
)
def test_draft_request_refresh_node(include_data_sources, expected_params):
    draft = draft_request_refresh_node(
        SELF_LINK, include_data_sources=include_data_sources
    )
    assert draft.method == "GET"
    assert draft.url == SELF_LINK
    assert draft.params == expected_params
    assert draft.headers == {"Accept": MSGPACK_MIMETYPE}


def test_draft_request_read_asset_manifest():
    draft = draft_request_read_asset_manifest(SELF_LINK, 7)
    assert draft.method == "GET"
    assert draft.url == "http://localhost:8000/api/v1/asset/manifest/a/b"
    assert draft.params == {"id": 7}
    # The asset endpoints respond in plain JSON; no Accept header is sent.
    assert draft.headers == {}


def test_draft_request_close_stream():
    draft = draft_request_close_stream(SELF_LINK)
    assert draft.method == "DELETE"
    assert draft.url == "http://localhost:8000/api/v1/stream/close/a/b"
    assert draft.params == {}


@pytest.mark.parametrize(
    "content_type, specs_patch, expected",
    [
        (patch_mimetypes.JSON_PATCH, None, None),
        (
            patch_mimetypes.JSON_PATCH,
            [{"op": "add", "path": "/0", "value": "spec1"}],
            [{"op": "add", "path": "/0", "value": {"name": "spec1", "version": None}}],
        ),
        # Non-string values pass through unchanged.
        (
            patch_mimetypes.JSON_PATCH,
            [{"op": "remove", "path": "/0"}],
            [{"op": "remove", "path": "/0"}],
        ),
        # A `Spec` is normalized like a string.
        (
            patch_mimetypes.JSON_PATCH,
            [{"op": "add", "path": "/0", "value": Spec("spec1", version="2")}],
            [{"op": "add", "path": "/0", "value": {"name": "spec1", "version": "2"}}],
        ),
        (
            patch_mimetypes.MERGE_PATCH,
            ["spec1"],
            [{"name": "spec1", "version": None}],
        ),
    ],
)
def test_normalize_specs_patch(content_type, specs_patch, expected):
    original = deepcopy(specs_patch)
    normalized = normalize_specs_patch(specs_patch, content_type)
    assert normalized == expected
    # The caller's patch is left as it is.
    assert specs_patch == original
    # Idempotent: callers may normalize independently without coordinating.
    assert normalize_specs_patch(normalized, content_type) == expected


def test_apply_patch_rejects_unknown_content_type():
    with pytest.raises(ValueError):
        apply_patch({}, {}, "application/x-unknown-patch")


@pytest.mark.parametrize(
    "content_type, specs_patch, expected_specs, retry_policy",
    [
        # A JSON Patch may hold operations that are not idempotent, so it is
        # retried only if the server cannot have processed it.
        (patch_mimetypes.JSON_PATCH, None, None, RetryPolicy.IF_UNPROCESSED),
        # Specs given as strings are normalized in the body.
        (
            patch_mimetypes.JSON_PATCH,
            [{"op": "add", "path": "/0", "value": "spec1"}],
            [{"op": "add", "path": "/0", "value": {"name": "spec1", "version": None}}],
            RetryPolicy.IF_UNPROCESSED,
        ),
        # A merge patch sets values, so it can be repeated.
        (
            patch_mimetypes.MERGE_PATCH,
            ["spec1"],
            [{"name": "spec1", "version": None}],
            RetryPolicy.IDEMPOTENT,
        ),
    ],
    ids=["json-patch", "json-patch-specs", "merge-patch-specs"],
)
def test_draft_request_patch_metadata(
    content_type, specs_patch, expected_specs, retry_policy
):
    metadata_patch = (
        [{"op": "add", "path": "/color", "value": "red"}]
        if content_type == patch_mimetypes.JSON_PATCH
        else {"color": "red"}
    )
    draft = draft_request_patch_metadata(
        SELF_LINK,
        content_type=content_type,
        metadata_patch=metadata_patch,
        specs_patch=specs_patch,
        access_tags_patch=None,
        drop_revision=True,
    )
    assert draft.method == "PATCH"
    assert draft.url == SELF_LINK
    assert draft.params == {"drop_revision": True}
    assert draft.headers == {"Content-Type": JSON_MIMETYPE}
    assert orjson.loads(draft.content) == {
        "content-type": content_type,
        "metadata": metadata_patch,
        "specs": expected_specs,
        "access_tags": None,
    }
    assert draft.retry_policy is retry_policy


def test_apply_patch():
    assert apply_patch(
        {"color": "blue"},
        [{"op": "replace", "path": "/color", "value": "red"}],
        patch_mimetypes.JSON_PATCH,
    ) == {"color": "red"}
    assert apply_patch(
        {"color": "blue"}, {"color": "red"}, patch_mimetypes.MERGE_PATCH
    ) == {"color": "red"}


LOCAL_OUTCOMES = {
    "metadata": {"color": "red"},
    "specs": [{"name": "spec1", "version": None}],
    "access_tags": ["tag1"],
}


@pytest.mark.parametrize(
    "content, submitted, expected",
    [
        # The server's response echoes nothing: the local outcomes stand.
        ({}, LOCAL_OUTCOMES, LOCAL_OUTCOMES),
        # A server-side validator modified the metadata and access tags: the
        # response's values are canonical. Specs are always the local outcome.
        (
            {
                "metadata": {"validated": True},
                "specs": [{"name": "rewritten", "version": None}],
                "access_tags": ["granted"],
            },
            LOCAL_OUTCOMES,
            {
                "metadata": {"validated": True},
                "specs": [{"name": "spec1", "version": None}],
                "access_tags": ["granted"],
            },
        ),
        # Fields that were neither submitted nor returned are absent.
        ({}, {}, {}),
        # The response may carry a field that was not submitted: a validator
        # can rewrite the metadata when only the specs are submitted. Specs
        # given as strings are normalized.
        (
            {"metadata": {"validated": True}, "access_tags": ["granted"]},
            {"specs": ["spec1"]},
            {
                "metadata": {"validated": True},
                "specs": [{"name": "spec1", "version": None}],
                "access_tags": ["granted"],
            },
        ),
    ],
    ids=["local-outcomes", "server-values", "untouched", "unsubmitted-from-server"],
)
def test_merge_mutated_attributes(content, submitted, expected):
    assert merge_mutated_attributes(content, **submitted) == expected


def test_draft_request_replace_metadata():
    draft = draft_request_replace_metadata(
        SELF_LINK,
        metadata={"color": "red"},
        specs=["spec1"],  # normalized in the body
        access_tags=["tag1"],
    )
    assert draft.method == "PUT"
    assert draft.url == SELF_LINK
    assert draft.params == {}
    assert draft.headers == {"Content-Type": JSON_MIMETYPE}
    body = orjson.loads(draft.content)
    assert body == {
        "metadata": {"color": "red"},
        "specs": [{"name": "spec1", "version": None}],
        "access_tags": ["tag1"],
    }


def make_array_data_source(**kwargs):
    structure = ArrayStructure(
        shape=(3,),
        chunks=((3,),),
        data_type=BuiltinDtype.from_numpy_dtype(numpy.dtype("int64")),
    )
    return DataSource(
        structure=structure, structure_family=StructureFamily.array, **kwargs
    )


def make_create_recipe(
    structure_family="array", data_sources=None, **overrides
) -> CreateNodeRecipe:
    if data_sources is None:
        data_sources = [make_array_data_source()] if structure_family == "array" else []
    kwargs = {
        "key": "x",
        "metadata": {"color": "blue"},
        "specs": ["SomeSpec"],
        "access_tags": None,
        "library_version": "0.2.4",
        **overrides,
    }
    return CreateNodeRecipe.for_new_node(
        SELF_LINK + "/", ["a", "b"], structure_family, data_sources, **kwargs
    )


# Create flow


def test_for_new_node():
    recipe = make_create_recipe()
    assert recipe.key == "x"
    assert recipe.draft.method == "POST"
    assert recipe.draft.url == SELF_LINK + "/"
    assert recipe.draft.params == {}
    assert recipe.draft.headers == {
        "Accept": MSGPACK_MIMETYPE,
        "Content-Type": JSON_MIMETYPE,
    }
    # The create flow orchestrates its own retries across attempts.
    assert recipe.draft.retry_policy is RetryPolicy.NONE
    body = orjson.loads(recipe.draft.content)
    assert body["id"] == "x"
    assert body["ancestors"] == ["a", "b"]
    assert body["structure_family"] == "array"
    assert body["metadata"] == {"color": "blue"}
    assert body["specs"] == [{"name": "SomeSpec", "version": None}]
    assert body["access_tags"] is None
    (data_source,) = body["data_sources"]
    assert data_source["structure_family"] == "array"
    assert data_source["structure"]["shape"] == [3]
    # The item skeleton carries the same attributes, to be completed by
    # `CreateNodeRecipe.merge` once the create succeeds.
    attributes = recipe.item["attributes"]
    assert attributes["ancestors"] == ["a", "b"]
    assert attributes["structure_family"] == StructureFamily.array
    assert attributes["specs"] == [{"name": "SomeSpec", "version": None}]
    # The normalized context used by `merge` and `matches_existing` is
    # stored on the recipe itself.
    assert recipe.structure_family == StructureFamily.array
    assert recipe.specs == [{"name": "SomeSpec", "version": None}]
    assert recipe.metadata == {"color": "blue"}


def test_for_new_node_generates_key():
    # With no key supplied, one is generated client-side so that all retries
    # of this request share it (an idempotency token), and it is sent as the
    # node's id.
    recipe = make_create_recipe(key=None)
    uuid.UUID(recipe.key)  # a valid UUID
    assert orjson.loads(recipe.draft.content)["id"] == recipe.key
    assert make_create_recipe(key=None).key != recipe.key


@pytest.mark.parametrize(
    "metadata, expected",
    [
        (None, {}),
        # `safe_json_dump` normalizes numpy scalars and arrays to JSON types.
        (
            {"count": numpy.int64(3), "vals": numpy.arange(2)},
            {"count": 3, "vals": [0, 1]},
        ),
    ],
    ids=["default-empty", "numpy-normalized"],
)
def test_for_new_node_metadata(metadata, expected):
    # The request body and the recipe's own copy agree.
    recipe = make_create_recipe(metadata=metadata)
    assert orjson.loads(recipe.draft.content)["metadata"] == expected
    assert recipe.metadata == expected


@pytest.mark.parametrize(
    "assets, expected_url",
    [
        # A create whose data sources reference existing assets registers
        # them, via `/register`; otherwise it posts to the node's own
        # `/metadata` endpoint.
        ([], SELF_LINK + "/"),
        (
            [
                Asset(
                    data_uri="file:///tmp/x.csv",
                    is_directory=False,
                    parameter="data_uri",
                )
            ],
            SELF_LINK.replace("/metadata/", "/register/", 1) + "/",
        ),
    ],
    ids=["metadata", "register"],
)
def test_for_new_node_endpoint_choice(assets, expected_url):
    recipe = make_create_recipe(
        data_sources=[make_array_data_source(assets=assets)],
        metadata=None,
        specs=None,
    )
    assert recipe.draft.url == expected_url


@pytest.mark.parametrize(
    "library_version, properties_sent",
    [
        # Servers older than 0.2.4 can not accept the data source
        # "properties" field, so it is stripped from the body.
        ("0.2.3", False),
        ("0.2.4", True),
        ("0.3.0", True),
    ],
)
def test_for_new_node_properties_backcompat(library_version, properties_sent):
    recipe = make_create_recipe(library_version=library_version)
    (data_source,) = orjson.loads(recipe.draft.content)["data_sources"]
    assert ("properties" in data_source) is properties_sent


@pytest.mark.parametrize(
    "exc, may_have_reached_server, expected",
    [
        # Only a 409 after a possibly-received attempt offers adoption,
        # including for the ClientError subclass that handle_error raises.
        # (Which failures count as "possibly received" is covered by the
        # failure-taxonomy matrix in `test_protocol.py`.)
        (_http_status_error(409), True, True),
        (_http_status_error(409, ClientError), True, True),
        # A clean 409 (no attempt may have reached the server) does not.
        (_http_status_error(409), False, False),
        # Nothing else offers adoption, flag or no flag.
        (_http_status_error(400), True, False),
        (_http_status_error(500), True, False),
        (httpx.ReadTimeout("x"), True, False),
        (ValueError("x"), True, False),
    ],
)
def test_should_try_adopt(exc, may_have_reached_server, expected):
    assert CreateNodeRecipe.should_try_adopt(exc, may_have_reached_server) is expected


EXISTING_ATTRS = {
    "structure_family": "container",
    "specs": [
        {"name": "SpecA", "version": None},
        {"name": "SpecB", "version": "2"},
    ],
    "metadata": {"color": "blue", "count": 3},
}


@pytest.mark.parametrize(
    "overrides, existing, expected_mismatch",
    [
        # Specs may be given as Spec objects or strings; they compare
        # normalized.
        ({}, EXISTING_ATTRS, None),
        (
            {"specs": None, "metadata": None},
            {"structure_family": "container", "specs": [], "metadata": {}},
            None,
        ),
        # The submitted metadata is compared after the same JSON round-trip
        # normalization that a create applies: numpy types become JSON types.
        (
            {"metadata": {"color": "blue", "count": numpy.int64(3)}},
            EXISTING_ATTRS,
            None,
        ),
        ({"structure_family": "array"}, EXISTING_ATTRS, "structure_family"),
        ({"specs": ["SpecA"]}, EXISTING_ATTRS, "specs"),
        # Spec order is significant (e.g. client dispatch uses the first
        # recognized spec), so the same specs in a different order mismatch.
        (
            {"specs": [Spec("SpecB", version="2"), "SpecA"]},
            EXISTING_ATTRS,
            "specs",
        ),
        ({"metadata": {"color": "red", "count": 3}}, EXISTING_ATTRS, "metadata"),
    ],
    ids=[
        "match",
        "match-empty",
        "match-numpy-normalized",
        "family-mismatch",
        "specs-mismatch",
        "specs-order-mismatch",
        "metadata-mismatch",
    ],
)
def test_matches_existing(overrides, existing, expected_mismatch):
    recipe = make_create_recipe(
        **{
            "structure_family": "container",
            "specs": ["SpecA", Spec("SpecB", version="2")],
            "metadata": {"color": "blue", "count": 3},
            **overrides,
        }
    )
    mismatch = recipe.matches_existing(existing)
    if expected_mismatch is None:
        assert mismatch is None
    else:
        assert expected_mismatch in mismatch


@pytest.mark.parametrize(
    "response_extras, expected_metadata, expected_data_sources, expected_access_tags",
    [
        # With nothing relevant in the response, the submitted metadata is
        # replaced by the recipe's JSON-normalized copy.
        ({}, {"count": 3}, [], None),
        # Metadata, data sources, and access tags returned by the server (e.g.
        # filled in by a validator) replace the submitted copies.
        (
            {
                "metadata": {"count": 3, "server_added": 1},
                "data_sources": [{"id": 7}],
                "access_tags": ["tag"],
            },
            {"count": 3, "server_added": 1},
            [{"id": 7}],
            ["tag"],
        ),
    ],
    ids=["defaults", "server-overrides"],
)
def test_merge_container(
    response_extras, expected_metadata, expected_data_sources, expected_access_tags
):
    recipe = make_create_recipe(
        structure_family="container",
        metadata={"count": numpy.int64(3)},
        specs=None,
    )
    content = {"id": "x", "links": {"self": SELF_LINK + "/x"}, **response_extras}
    item = recipe.merge(content)
    assert item is recipe.item  # merged in place
    assert item["id"] == "x"
    assert item["links"] == {"self": SELF_LINK + "/x"}
    attributes = item["attributes"]
    # The create response never includes a structure (see
    # `PostMetadataResponse`): a container gets the local placeholder.
    assert attributes["structure"] == {"contents": None, "count": None}
    assert attributes["metadata"] == expected_metadata
    assert attributes["data_sources"] == expected_data_sources
    assert attributes["access_tags"] == expected_access_tags


@pytest.mark.parametrize("as_dict", [True, False], ids=["dict", "dataclass"])
def test_merge_array_structure_is_a_dataclass(as_dict):
    # A data source may carry its structure as a dict; the structure used
    # for client dispatch is always the matching dataclass.
    data_source = make_array_data_source()
    structure = data_source.structure
    if as_dict:
        data_source = DataSource(
            structure=asdict(structure), structure_family=StructureFamily.array
        )
    recipe = make_create_recipe(data_sources=[data_source])
    item = recipe.merge({"id": "x", "links": {}})
    assert isinstance(item["attributes"]["structure"], ArrayStructure)
    assert item["attributes"]["structure"] == structure


@pytest.mark.parametrize(
    "keys, expected",
    [
        (("a",), ("a",)),
        (("a", "b", "c"), ("a", "b", "c")),
        # Each key may itself contain slashes.
        (("a/b", "c"), ("a", "b", "c")),
        (("/a/b/",), ("a", "b")),
    ],
)
def test_collapse_key_segments(keys, expected):
    assert collapse_key_segments(keys) == expected


@pytest.mark.parametrize(
    "include_data_sources, expected_params",
    [(False, {}), (True, {"include_data_sources": True})],
)
def test_draft_request_lookup_node(include_data_sources, expected_params):
    # The path segments are appended to the node's own (trailing-slash
    # normalized) metadata link, jumping down the tree in one request.
    draft = draft_request_lookup_node(
        SELF_LINK + "/", ("c", "d"), include_data_sources=include_data_sources
    )
    assert draft.method == "GET"
    assert draft.url == f"{SELF_LINK}/c/d"
    assert draft.params == expected_params
    assert draft.headers == {"Accept": MSGPACK_MIMETYPE}


@pytest.mark.parametrize(
    "self_link, key, expected_url",
    [
        (SELF_LINK, "c", f"{SELF_LINK}/c"),
        # A trailing slash on the container's link (as on the root node's)
        # does not double up in the child's URL.
        (SELF_LINK + "/", "c", f"{SELF_LINK}/c"),
        # Without a key, the node at the link itself is deleted.
        (SELF_LINK, None, SELF_LINK),
    ],
    ids=["child", "child-of-trailing-slash", "self"],
)
def test_draft_request_delete_node(self_link, key, expected_url):
    draft = draft_request_delete_node(
        self_link, key, recursive=True, external_only=False
    )
    assert draft.method == "DELETE"
    assert draft.url == expected_url
    assert draft.params == {"recursive": True, "external_only": False}
    assert draft.content is None


@pytest.mark.parametrize(
    "key, encoded",
    [("run#1", "run%231"), ("a?b=c", "a%3Fb%3Dc"), ("a b", "a%20b"), ("é", "%C3%A9")],
)
def test_node_keys_are_percent_encoded(key, encoded):
    # A key may hold characters that have a meaning in a URL. Unencoded, "#"
    # starts a fragment and "?" a query, and the request addresses another node.
    lookup = draft_request_lookup_node(SELF_LINK, ("c", key))
    assert lookup.url == f"{SELF_LINK}/c/{encoded}"
    assert lookup.params == {}
    delete = draft_request_delete_node(
        SELF_LINK, key, recursive=False, external_only=True
    )
    assert delete.url == f"{SELF_LINK}/{encoded}"
    assert delete.params == {"recursive": False, "external_only": True}


@pytest.mark.parametrize(
    "current, update, expected",
    [
        # The patch expresses a `dict.update`-like change against the current
        # metadata: existing keys not mentioned are preserved.
        (
            {"a": 1, "b": {"c": 2}},
            {"b": {"c": 3}, "d": 4},
            {"a": 1, "b": {"c": 3}, "d": 4},
        ),
        ({"a": 1, "b": 2}, {"b": DELETE_KEY}, {"a": 1}),
    ],
    ids=["update", "delete-key"],
)
def test_build_metadata_patches_metadata(current, update, expected):
    attributes = {
        "metadata": current,
        "specs": [{"name": "s1", "version": None}],
        "access_tags": ["t1"],
    }
    metadata_patch, specs_patch, access_tags_patch = build_metadata_patches(
        attributes, metadata=update
    )
    assert apply_patch(current, metadata_patch, patch_mimetypes.JSON_PATCH) == expected
    # Fields not submitted are not patched.
    assert specs_patch is None
    assert access_tags_patch is None


def test_build_metadata_patches_specs_and_access_tags():
    attributes = {
        "metadata": {},
        "specs": [{"name": "s1", "version": None}],
        "access_tags": ["t1"],
    }
    metadata_patch, specs_patch, access_tags_patch = build_metadata_patches(
        attributes, specs=["s1", "s2"], access_tags=["t1", "t2"]
    )
    assert metadata_patch == []
    # The specs patch is expressed against the current list of spec names.
    assert apply_patch(["s1"], specs_patch, patch_mimetypes.JSON_PATCH) == ["s1", "s2"]
    assert apply_patch(["t1"], access_tags_patch, patch_mimetypes.JSON_PATCH) == [
        "t1",
        "t2",
    ]
    # An empty list of access tags is a no-op, not a deletion.
    _, _, empty_tags_patch = build_metadata_patches(attributes, access_tags=[])
    assert empty_tags_patch is None


def test_build_metadata_patches_rejects_non_mapping_metadata():
    with pytest.raises(ValueError):
        build_metadata_patches({"metadata": {}}, metadata=[1, 2, 3])
