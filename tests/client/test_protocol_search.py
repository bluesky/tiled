"""Unit tests for the search protocol layer (`tiled.client._protocol.search`).

These tests exercise the generic paginated-collection builders, the query
parameter encoding, and the container-children specialization as plain
functions and dataclasses, with no server and no I/O.
"""

import pytest

from tiled.client._protocol.search import (
    ChildrenSearchBuilder,
    DeepSearchBuilder,
    PaginatedCollectionBuilder,
)
from tiled.queries import FullText, Key, KeyLookup, queries_to_params

LINK = "http://localhost:8000/api/v1/revisions/a/b"
SELF_LINK = "http://localhost:8000/api/v1/metadata/a/b"
SEARCH_LINK = "http://localhost:8000/api/v1/search/a/b"
SEARCH_DEEP_LINK = "http://localhost:8000/api/v1/search-deep/a/b"
MSGPACK_MIMETYPE = "application/x-msgpack"

QUERIES = [FullText("hello")]
SORTING = [("color", 1)]
QUERIES_AS_PARAMS = {"filter[fulltext][condition][text]": ["hello"]}
SORTING_AS_PARAMS = {"sort": ["color"]}


def test_first_page_link():
    builder = PaginatedCollectionBuilder(LINK)
    assert builder.first_page_link(10) == f"{LINK}?page[offset]=10"
    assert builder.first_page_link(10, 5) == f"{LINK}?page[offset]=10&page[limit]=5"
    # A zero limit is a count-only page and must not read as "no limit".
    assert builder.first_page_link(0, 0) == f"{LINK}?page[offset]=0&page[limit]=0"


def test_draft_request_read_page_applies_fixed_params_to_every_page():
    builder = PaginatedCollectionBuilder(LINK, fixed_params={"select_metadata": False})
    # A server-provided next link carries its own pagination query; the
    # collection's fixed parameters are re-applied alongside it.
    next_link = f"{LINK}?page[offset]=100&page[limit]=100"
    draft = builder.draft_request_read_page(next_link)
    assert draft.method == "GET"
    assert draft.params == {
        "page[offset]": ["100"],
        "page[limit]": ["100"],
        "select_metadata": False,
    }
    assert draft.headers == {"Accept": MSGPACK_MIMETYPE}


def test_draft_request_read_page_extra_params():
    builder = PaginatedCollectionBuilder(LINK, fixed_params={"a": 1})
    draft = builder.draft_request_read_page(LINK, extra_params={"fields": ""})
    assert draft.params == {"a": 1, "fields": ""}


def test_draft_request_count():
    builder = PaginatedCollectionBuilder(LINK, fixed_params={"max_depth": 2})
    draft = builder.draft_request_count()
    assert draft.method == "GET"
    assert draft.url == LINK
    assert draft.params == {"fields": "count", "max_depth": 2}
    assert draft.headers == {"Accept": MSGPACK_MIMETYPE}


def test_parse_response_count():
    assert PaginatedCollectionBuilder.parse_response_count({"meta": {"count": 7}}) == 7


def test_queries_to_params():
    assert queries_to_params(FullText("hello")) == QUERIES_AS_PARAMS
    assert queries_to_params() == {}


def test_from_queries():
    builder = ChildrenSearchBuilder.from_queries(SEARCH_LINK, QUERIES, SORTING)
    assert builder.link == SEARCH_LINK
    assert builder.fixed_params == QUERIES_AS_PARAMS
    assert builder.sorting == (("color", 1),)
    empty = ChildrenSearchBuilder.from_queries(SEARCH_LINK, [], [])
    assert empty.fixed_params == {}


@pytest.mark.parametrize(
    "sorting, expected, expected_reversed",
    [
        (
            [("color", 1), ("height", -1)],
            {"sort": ["color", "-height"]},
            {"sort": ["-color", "height"]},
        ),
        # An explicit "+" prefix means ascending in the HTTP API, the same
        # as no prefix; it is normalized away in either direction.
        ([("+color", 1)], {"sort": ["color"]}, {"sort": ["-color"]}),
        # A "-" prefix flips the key's direction, so reversing it never
        # yields a doubled prefix.
        ([("-color", 1)], {"sort": ["-color"]}, {"sort": ["color"]}),
        ([("-color", -1)], {"sort": ["color"]}, {"sort": ["-color"]}),
        # The server-default sorting encodes to nothing (no `sort`
        # parameter); its reverse is expressed as "-".
        ([("", 1)], {}, {"sort": ["-"]}),
        ([], {}, {}),
    ],
)
def test_from_queries_sorting_params(sorting, expected, expected_reversed):
    builder = ChildrenSearchBuilder.from_queries(SEARCH_LINK, [], sorting)
    assert builder.sorting_params == expected
    # A page read backwards carries the reversed sorting.
    backward = builder.draft_request_read_page(SEARCH_LINK, direction=-1)
    assert backward.params == expected_reversed


@pytest.mark.parametrize(
    "contents, queries, sorting, expected",
    [
        # No inlined contents: nothing to serve from.
        (None, [], [("_", 1)], False),
        # Empty inlined contents still serve (the container is empty).
        ({}, [], [("_", 1)], True),
        ({"a": {}}, [], [("_", 1)], True),
        ({"a": {}}, [], [], True),
        # Queries filter, which the inlined contents do not reflect.
        ({"a": {}}, [FullText("x")], [("_", 1)], False),
        # Any sorting other than absent or the server default disqualifies,
        # including the client-side [("", 1)] fallback.
        ({"a": {}}, [], [("", 1)], False),
        ({"a": {}}, [], [("color", 1)], False),
    ],
)
def test_may_serve_from_inlined_contents(contents, queries, sorting, expected):
    assert (
        ChildrenSearchBuilder.may_serve_from_inlined_contents(
            contents, queries, sorting
        )
        is expected
    )


def test_children_draft_request_count():
    draft = ChildrenSearchBuilder.from_queries(
        SEARCH_LINK, QUERIES, SORTING
    ).draft_request_count()
    assert draft.method == "GET"
    assert draft.url == SEARCH_LINK
    assert draft.params == {
        "fields": "count",
        **QUERIES_AS_PARAMS,
        **SORTING_AS_PARAMS,
    }
    assert draft.headers == {"Accept": MSGPACK_MIMETYPE}


@pytest.mark.parametrize(
    "queries, sorting, kwargs, expected_params",
    [
        # A keys-only page requests no attribute fields: only the entry ids.
        (
            QUERIES,
            SORTING,
            {"keys_only": True},
            {"fields": "", **QUERIES_AS_PARAMS, **SORTING_AS_PARAMS},
        ),
        # An items page requests full attributes, optionally with data sources.
        ([], [], {"include_data_sources": True}, {"include_data_sources": True}),
        # A negative direction iterates backwards: the reversed sorting is sent.
        (
            QUERIES,
            SORTING,
            {"keys_only": True, "direction": -1},
            {"fields": "", **QUERIES_AS_PARAMS, "sort": ["-color"]},
        ),
        # Extra parameters ride along with the fixed ones.
        (
            QUERIES,
            SORTING,
            {"extra_params": {"select_metadata": "color"}},
            {"select_metadata": "color", **QUERIES_AS_PARAMS, **SORTING_AS_PARAMS},
        ),
    ],
    ids=["keys-only", "items", "backward", "extra-params"],
)
def test_children_draft_request_read_page(queries, sorting, kwargs, expected_params):
    builder = ChildrenSearchBuilder.from_queries(SEARCH_LINK, queries, sorting)
    draft = builder.draft_request_read_page(builder.first_page_link(10, 5), **kwargs)
    assert draft.method == "GET"
    # The pagination query baked into the page link is preserved.
    assert draft.params == {
        "page[offset]": ["10"],
        "page[limit]": ["5"],
        **expected_params,
    }
    assert draft.headers == {"Accept": MSGPACK_MIMETYPE}


def test_draft_request_lookup_key():
    # A lookup under queries is itself a search: the key is expressed as a
    # KeyLookup query alongside the node's own queries.
    draft = ChildrenSearchBuilder.from_queries(
        SEARCH_LINK, QUERIES, SORTING
    ).draft_request_lookup_key("c", include_data_sources=True)
    assert draft.method == "GET"
    assert draft.url == SEARCH_LINK
    assert draft.params == {
        "filter[lookup][condition][key]": ["c"],
        **QUERIES_AS_PARAMS,
        **SORTING_AS_PARAMS,
        "include_data_sources": True,
    }
    assert draft.headers == {"Accept": MSGPACK_MIMETYPE}


def test_draft_request_lookup_key_within_a_key_lookup_search():
    # The container may itself be filtered by a KeyLookup. Both keys are
    # sent, and the server requires each to match, so looking up another
    # key finds nothing.
    builder = ChildrenSearchBuilder.from_queries(SEARCH_LINK, [KeyLookup("k0")], [])
    draft = builder.draft_request_lookup_key("k1")
    assert draft.params == {"filter[lookup][condition][key]": ["k0", "k1"]}
    # The builder's own parameters are left as they are.
    assert builder.fixed_params == {"filter[lookup][condition][key]": ["k0"]}


def test_draft_request_read_distinct():
    draft = ChildrenSearchBuilder.from_queries(
        SEARCH_LINK, QUERIES, SORTING
    ).draft_request_read_distinct(SELF_LINK, ("color", "shape"), False, True, True)
    assert draft.method == "GET"
    assert draft.url == SELF_LINK.replace("/metadata", "/distinct", 1)
    assert draft.params == {
        "metadata": ("color", "shape"),
        "structure_families": False,
        "specs": True,
        "counts": True,
        **QUERIES_AS_PARAMS,
    }
    assert draft.headers == {"Accept": MSGPACK_MIMETYPE}


def test_deep_search_builder_from_queries():
    # The encoded queries, the optional depth limit, and the data-sources
    # flag are fixed at construction and applied to every draft.
    builder = DeepSearchBuilder.from_queries(
        SEARCH_DEEP_LINK,
        [Key("color") == "red"],
        max_depth=2,
        include_data_sources=True,
    )
    draft = builder.draft_request_read_page(builder.first_page_link(0, 10))
    assert draft.params["filter[eq][condition][key]"] == ["color"]
    assert draft.params["max_depth"] == 2
    assert draft.params["include_data_sources"] is True
    # Both options are omitted by default.
    builder = DeepSearchBuilder.from_queries(SEARCH_DEEP_LINK, [])
    assert builder.fixed_params == {}


@pytest.mark.parametrize("param", ["page[offset]", "page[cursor]", "page[limit]"])
@pytest.mark.parametrize(
    "make_builder",
    [
        lambda: PaginatedCollectionBuilder(SEARCH_LINK),
        lambda: ChildrenSearchBuilder.from_queries(SEARCH_LINK, QUERIES, SORTING),
    ],
    ids=["collection", "children"],
)
def test_explicit_pagination_params_are_rejected(make_builder, param):
    # Pagination belongs to the page link; an explicitly passed pagination
    # parameter would override the link's and desynchronize the position.
    with pytest.raises(ValueError):
        make_builder().draft_request_read_page(SEARCH_LINK, extra_params={param: 0})
    with pytest.raises(ValueError):
        PaginatedCollectionBuilder(SEARCH_LINK, fixed_params={param: 0})
