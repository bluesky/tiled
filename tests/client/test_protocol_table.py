"""Unit tests for the table protocol layer (`tiled.client._protocol.table`).

These tests exercise read recipes, write-request builders, data-source
builders, and response parsers as plain functions, with no server and no I/O.
"""

import meteorjson as orjson
import numpy
import pandas
import pandas.testing
import pyarrow
import pytest

from tiled.client._protocol.request import RequestDraft, RetryPolicy
from tiled.client._protocol.table import (
    TableReadRecipe,
    data_source_for_appendable_table,
    data_source_from_table,
    draft_request_append_table_partition,
    draft_request_write_table_full,
    draft_request_write_table_partition,
)
from tiled.serialization.table import deserialize_arrow, serialize_arrow
from tiled.structures.core import StructureFamily
from tiled.utils import APACHE_ARROW_FILE_MIME_TYPE

FULL_LINK = "http://localhost:8000/api/v1/table/full/a/b"
# The server provides the partition link with the `partition` query parameter
# as a URL template with an `index` placeholder.
PARTITION_LINK = "http://localhost:8000/api/v1/table/partition/a/b?partition={index}"
JSON_MIMETYPE = "application/json"


def make_dataframe(start=0, stop=3):
    index = range(start, stop)
    return pandas.DataFrame({"A": [i * 10 for i in index], "B": list(index)}, index)


@pytest.mark.parametrize(
    "url_limit, columns, method, column_param, headers, content",
    [
        # Selected columns ride in the URL as a repeated `column` parameter.
        (2000, ["A", "B"], "GET", {"column": ["A", "B"]}, {}, None),
        # With no selection, no `column` parameter is sent.
        (2000, None, "GET", {}, {}, None),
        # When the URL would be too long, the columns move to the body of a
        # POST; `partition` stays a query parameter.
        (
            0,
            ["A", "B"],
            "POST",
            {},
            {"Content-Type": JSON_MIMETYPE},
            orjson.dumps(["A", "B"]),
        ),
        # With no selection there is nothing to move to the body: the
        # fallback POST carries no body and no `Content-Type` header.
        (0, None, "POST", {}, {}, None),
    ],
    ids=["get-columns", "get-all", "post-columns", "post-all"],
)
def test_read_partition_recipe(
    monkeypatch, url_limit, columns, method, column_param, headers, content
):
    monkeypatch.setattr(RequestDraft, "URL_CHARACTER_LIMIT", url_limit)
    draft = TableReadRecipe.for_partition(PARTITION_LINK, 2, columns).draft
    assert draft.method == method
    assert draft.url == PARTITION_LINK
    # The baked `partition` template in the link's query is overridden by the
    # actual partition index.
    assert draft.params == {"partition": 2, **column_param}
    assert draft.headers == {"Accept": APACHE_ARROW_FILE_MIME_TYPE, **headers}
    assert draft.content == content


def test_draft_request_write_table_full():
    dataframe = make_dataframe()
    draft = draft_request_write_table_full(FULL_LINK, dataframe)
    assert draft.method == "PUT"
    assert draft.url == FULL_LINK
    assert draft.params == {}
    assert draft.headers == {"Content-Type": APACHE_ARROW_FILE_MIME_TYPE}
    # The body is Arrow IPC file bytes encoding the dataframe.
    pandas.testing.assert_frame_equal(deserialize_arrow(draft.content), dataframe)


@pytest.mark.parametrize(
    "build, expected_method, retry_policy",
    [
        (draft_request_write_table_partition, "PUT", RetryPolicy.IDEMPOTENT),
        # Appending rows is not idempotent, so the builder declares the
        # conservative policy and every sending shell honors it.
        (
            # The table has three partitions.
            lambda link, partition, dataframe: draft_request_append_table_partition(
                link, 3, partition, dataframe
            ),
            "PATCH",
            RetryPolicy.IF_UNPROCESSED,
        ),
    ],
    ids=["write", "append"],
)
def test_draft_write_and_append_partition_requests(
    build, expected_method, retry_policy
):
    dataframe = make_dataframe()
    draft = build(PARTITION_LINK, 2, dataframe)
    # The partition index fills the URL template and is folded back into params.
    assert draft.method == expected_method
    assert draft.url == PARTITION_LINK.format(index=2)
    assert draft.params == {"partition": ["2"]}
    assert draft.headers == {"Content-Type": APACHE_ARROW_FILE_MIME_TYPE}
    assert draft.retry_policy is retry_policy
    pandas.testing.assert_frame_equal(deserialize_arrow(draft.content), dataframe)


@pytest.mark.parametrize(
    "build",
    [
        draft_request_write_table_partition,
        lambda link, partition, dataframe: draft_request_append_table_partition(
            link, 3, partition, dataframe
        ),
    ],
    ids=["write", "append"],
)
def test_data_before_partition_is_rejected(build):
    # The data in the place of the partition index is reported with the
    # order to use, before anything is sent.
    with pytest.raises(TypeError, match=r"\(partition, dataframe\)"):
        build(PARTITION_LINK, make_dataframe(), 2)
    # Only an integer is an index.
    for not_an_index in (2.0, "2", True, None):
        with pytest.raises(TypeError, match=r"\(partition, dataframe\)"):
            build(PARTITION_LINK, not_an_index, make_dataframe())
    # Any integer is an index, e.g. a numpy integer.
    assert build(PARTITION_LINK, numpy.int64(2), make_dataframe()).params == {
        "partition": ["2"]
    }


@pytest.mark.parametrize("partition", [3, -1])
def test_append_partition_checks_the_partition_index(partition):
    # The table has three partitions: 0, 1 and 2.
    with pytest.raises(ValueError, match="out of range"):
        draft_request_append_table_partition(
            PARTITION_LINK, 3, partition, make_dataframe()
        )


# Data sources submitted when creating table nodes


@pytest.mark.parametrize(
    "data",
    [
        pandas.DataFrame({"a": [1, 2, 3], "b": [4.0, 5.0, 6.0]}),
        # A table may also be given as a dict of columns.
        {"a": [1, 2, 3], "b": [4.0, 5.0, 6.0]},
    ],
    ids=["dataframe", "dict"],
)
def test_data_source_from_table(data):
    data_source = data_source_from_table(data)
    assert data_source.structure_family == StructureFamily.table
    assert data_source.mimetype is None
    assert data_source.structure.columns == ["a", "b"]
    assert data_source.structure.npartitions == 1


@pytest.mark.parametrize(
    "table_name, expected_parameters",
    [(None, {}), ("my_table", {"table_name": "my_table"})],
)
def test_data_source_for_appendable_table(table_name, expected_parameters):
    schema = pyarrow.schema([("a", pyarrow.int64()), ("b", pyarrow.float64())])
    data_source = data_source_for_appendable_table(schema, 2, table_name)
    assert data_source.structure_family == StructureFamily.table
    assert data_source.mimetype == "application/x-tiled-sql-table"
    assert data_source.parameters == expected_parameters
    assert data_source.structure.columns == ["a", "b"]
    assert data_source.structure.npartitions == 2


def test_wide_table_recipe():
    # The selection rides as a repeated `field` parameter; the Arrow encoding
    # is negotiated via the `format` parameter.
    recipe = TableReadRecipe.for_wide_table(
        "http://x/api/v1/container/full/a", ["u", "v"]
    )
    assert recipe.draft.method == "GET"
    assert recipe.draft.params == {
        "field": ["u", "v"],
        "format": APACHE_ARROW_FILE_MIME_TYPE,
    }


def test_read_recipe_parse_round_trip():
    expected = make_dataframe()
    content = bytes(serialize_arrow(APACHE_ARROW_FILE_MIME_TYPE, expected, {}))
    pandas.testing.assert_frame_equal(TableReadRecipe.parse_response(content), expected)
