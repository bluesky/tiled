"""
This tests tiled's writing routes with an in-memory store.

Persistent stores are being developed externally to the tiled package.
"""

import base64
import collections
import json
import math
import os
import pathlib
import threading
import uuid
from dataclasses import asdict
from datetime import datetime
from urllib.parse import urljoin, urlparse

import awkward
import boto3
import dask.dataframe
import httpx2 as httpx
import numpy
import pandas
import pandas.testing
import pyarrow
import pytest
import sparse
import stamina
from botocore.exceptions import ClientError as BotoClientError
from pandas.testing import assert_frame_equal
from starlette.status import (
    HTTP_200_OK,
    HTTP_400_BAD_REQUEST,
    HTTP_404_NOT_FOUND,
    HTTP_405_METHOD_NOT_ALLOWED,
    HTTP_409_CONFLICT,
    HTTP_415_UNSUPPORTED_MEDIA_TYPE,
    HTTP_422_UNPROCESSABLE_CONTENT,
)

from tiled.catalog import in_memory
from tiled.catalog.adapter import CatalogContainerAdapter
from tiled.client import Context, from_context, record_history
from tiled.client.utils import ClientError
from tiled.mimetypes import PARQUET_MIMETYPE
from tiled.queries import Key
from tiled.server.app import build_app
from tiled.storage import size_from_uri
from tiled.structures.array import ArrayStructure, BuiltinDtype
from tiled.structures.core import Spec, StructureFamily
from tiled.structures.data_source import DataSource
from tiled.structures.sparse import COOStructure
from tiled.structures.table import TableStructure
from tiled.utils import (
    APACHE_ARROW_FILE_MIME_TYPE,
    Conflicts,
    ensure_uri,
    patch_mimetypes,
    sanitize_uri,
)
from tiled.validation_registration import ValidationRegistry

from .utils import fail_with_status_code

validation_registry = ValidationRegistry()
validation_registry.register("SomeSpec", lambda *args, **kwargs: None)


@pytest.fixture
def tmp_s3_bucket():
    """Create a temporary S3 bucket and clean it up after tests."""
    if uri := os.getenv("TILED_TEST_BUCKET"):
        clean_uri, username, password = sanitize_uri(uri)
        parsed = urlparse(clean_uri)
        s3 = boto3.client(
            "s3",
            endpoint_url=f"{parsed.scheme}://{parsed.netloc}",
            aws_access_key_id=username or "bucketadmin",
            aws_secret_access_key=password or "bucketadmin",
            region_name="us-east-1",
        )

        bucket_name = f"test-{uuid.uuid4().hex}"
        s3.create_bucket(Bucket=bucket_name)

        try:
            yield urljoin(uri, "/" + bucket_name)  # full URI with credentials
        finally:
            # Cleanup: remove all objects and delete the bucket
            try:
                paginator = s3.get_paginator("list_objects_v2")
                for page in paginator.paginate(Bucket=bucket_name):
                    objects = [{"Key": o["Key"]} for o in page.get("Contents", [])]
                    if objects:
                        s3.delete_objects(
                            Bucket=bucket_name, Delete={"Objects": objects}
                        )
                s3.delete_bucket(Bucket=bucket_name)
            except BotoClientError as e:
                print(f"Warning: failed to delete test bucket {bucket_name}: {e}")

    else:
        yield None


def s3_storage(uri):
    "The `writable_storage` item for the test bucket at the given URI."
    return {
        "provider": "s3",
        "uri": uri,
        "config": {
            "virtual_hosted_style_request": False,
            "client_options": {"allow_http": True},
        },
    }


@pytest.fixture
def tree(tmpdir, tmp_s3_bucket):
    writable_storage = [f"duckdb:///{tmpdir / 'data.duckdb'}"]

    if tmp_s3_bucket:
        writable_storage.append(s3_storage(tmp_s3_bucket))

    writable_storage.append(ensure_uri(tmpdir / "data"))

    return in_memory(writable_storage=writable_storage)


@pytest.fixture(scope="module")
def module_tmp_path(tmp_path_factory: pytest.TempdirFactory) -> pathlib.Path:
    return tmp_path_factory.mktemp("temp")


@pytest.fixture(scope="module")
def metadata_client(module_tmp_path):
    catalog = in_memory(writable_storage=str(module_tmp_path))
    app = build_app(catalog)
    with Context.from_app(app) as context:
        client = from_context(context)
        client.write_array([1, 2, 3], key="invalid_check")
        yield client


def test_created_node_links_have_no_double_slash(tree):
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        with record_history() as history:
            x = client.write_array([1, 2, 3], key="x")
            y = client.create_container("c").write_array([1, 2, 3], key="y")
        for node in (x, y):
            for url in node.item["links"].values():
                assert "//" not in urlparse(url).path
        assert all("//" not in r.url.path for r in history.requests)


@pytest.mark.parametrize(
    "dt_units, kind, accepted",
    [
        ("[ns]", "M", True),
        ("[10m]", "m", True),
        ("[ns]", "i", False),  # Not a datetime or timedelta.
        ("[ns]|O", "M", False),  # Not a unit; would change the dtype.
    ],
)
def test_structure_dt_units_are_validated(tree, dt_units, kind, accepted):
    "The dtype string is built from the structure, which a client may supply."
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        structure = ArrayStructure.from_array(numpy.zeros(3, dtype="int64"))
        body = {
            "id": "x",
            "structure_family": "array",
            "metadata": {},
            "specs": [],
            "data_sources": [
                {
                    "structure_family": "array",
                    "structure": {
                        **asdict(structure),
                        "data_type": {
                            "endianness": "little",
                            "kind": kind,
                            "itemsize": 8,
                            "dt_units": dt_units,
                        },
                    },
                    "management": "writable",
                    "assets": [],
                    "parameters": {},
                }
            ],
        }

        response = client.context.http_client.post("/api/v1/metadata/", json=body)

        if accepted:
            assert response.status_code == HTTP_200_OK
            assert client["x"].dtype == numpy.dtype(f"<{kind}8{dt_units}")
        else:
            assert response.status_code == HTTP_422_UNPROCESSABLE_CONTENT
            assert "x" not in client


def test_write_array_full(tree):
    with Context.from_app(
        build_app(tree, validation_registry=validation_registry)
    ) as context:
        client = from_context(context)

        a = numpy.ones((5, 7))

        metadata = {"scan_id": 1, "method": "A"}
        specs = [Spec("SomeSpec")]
        with record_history() as history:
            client.write_array(a, metadata=metadata, specs=specs)
        # one request for metadata, one for data
        assert len(history.requests) == 1 + 1

        results = client.search(Key("scan_id") == 1)
        result = results.values().first()
        result_array = result.read()

        numpy.testing.assert_equal(result_array, a)
        assert result.metadata == metadata
        assert result.specs == specs


def test_write_large_array_full(tree):
    "Test that a large array is chunked"
    with Context.from_app(
        build_app(tree, validation_registry=validation_registry)
    ) as context:
        client = from_context(context)

        a = numpy.ones(100, dtype=numpy.uint8)
        # Low the limit so we can test on small data, for speed.
        original = client._SUGGESTED_MAX_UPLOAD_SIZE
        client._SUGGESTED_MAX_UPLOAD_SIZE = a.nbytes - 1
        try:
            metadata = {"scan_id": 1, "method": "A"}
            specs = [Spec("SomeSpec")]
            with record_history() as history:
                client.write_array(a, metadata=metadata, specs=specs)
            # one request for metadata, more than one for data
            assert len(history.requests) > 1 + 1

            results = client.search(Key("scan_id") == 1)
            result = results.values().first()
            result_array = result.read()

            numpy.testing.assert_equal(result_array, a)
            assert result.metadata == metadata
            assert result.specs == specs
        finally:
            client._SUGGESTED_MAX_UPLOAD_SIZE = original


@pytest.mark.parametrize(
    "shape, chunks",
    [((50, 30), (20, 15)), ((10, 1), (3, 1)), ((10, 1), (10, 1)), ((10,), (3,))],
)
def test_write_array_chunked(tree, shape, chunks):
    with Context.from_app(
        build_app(tree, validation_registry=validation_registry)
    ) as context:
        client = from_context(context)

        a = dask.array.arange(math.prod(shape)).reshape(shape).rechunk(chunks)

        metadata = {"scan_id": 1, "method": "A"}
        specs = [Spec("SomeSpec")]
        with record_history() as history:
            client.write_array(a, metadata=metadata, specs=specs)
        # one request for metadata, multiple for data
        assert len(history.requests) == 1 + a.npartitions

        results = client.search(Key("scan_id") == 1)
        result = results.values().first()
        result_array = result.read()

        numpy.testing.assert_equal(result_array, a.compute())
        assert result.metadata == metadata
        assert result.specs == specs


@pytest.mark.parametrize(
    "data, outcome",
    [
        ([0, 1, 2, 3], "cast"),  # int64 within the same kind as float64
        (numpy.arange(4, dtype="float32"), "cast"),
        (numpy.array(["a", "b", "c", "d"]), "dtype"),
        (numpy.ones(3), "elements"),
        (numpy.ones((2, 3)), "elements"),
    ],
    ids=["ints", "float32", "strings", "too-few", "too-many"],
)
def test_write_checks_dtype_and_shape(tree, data, outcome):
    "The server reads the bytes by the structure, so the data must fit it."
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        x = client.write_array(numpy.zeros(4, dtype="float64"), key="x")
        y = client.write_array(
            dask.array.zeros((2, 4), dtype="float64", chunks=(1, 4)), key="y"
        )

        if outcome == "cast":
            x.write(data)
            numpy.testing.assert_array_equal(x.read(), numpy.asarray(data))
            y.write_block(data, block=(1, 0))  # Four elements fit the (1, 4) block.
            numpy.testing.assert_array_equal(y.read()[1], numpy.asarray(data))
        else:
            with pytest.raises(ValueError, match=outcome):
                x.write(data)
            with pytest.raises(ValueError, match=outcome):
                y.write_block(data, block=(1, 0))
            numpy.testing.assert_array_equal(x.read(), numpy.zeros(4))


def test_extend_array(tree):
    "Extend an array with additional data, expanding its shape."
    with Context.from_app(
        build_app(tree, validation_registry=validation_registry)
    ) as context:
        client = from_context(context)

        a = numpy.ones((3, 2, 2))
        new_data = numpy.ones((1, 2, 2)) * 2
        full_array = numpy.concatenate((a, new_data), axis=0)

        # Upload a (3, 2, 2) array.
        ac = client.write_array(a)
        assert ac.shape == a.shape

        # Patching data into a region beyond the current extent of the array
        # raises Conflicts (catching a 409 from the server). Conflicts
        # subclasses ValueError, which this operation historically raised.
        with pytest.raises(Conflicts):
            ac.patch(new_data, offset=(3,))
        assert issubclass(Conflicts, ValueError)
        # With extend=True, the array is expanded.
        ac.patch(new_data, offset=(3,), extend=True)
        # The local cache of the structure is updated.
        assert ac.shape == full_array.shape
        actual = ac.read()
        # The array has the expected shape and data.
        assert actual.shape == full_array.shape
        numpy.testing.assert_equal(actual, full_array)

        # Overwrite data (do not extend).
        revised_data = numpy.ones((1, 2, 2)) * 3
        revised_array = full_array.copy()
        revised_array[3, :, :] = 3
        ac.patch(revised_data, offset=(3,))
        numpy.testing.assert_equal(ac.read(), revised_array)

        # Extend out of order.
        ones = numpy.ones((1, 2, 2))
        ac.patch(ones * 7, offset=(7,), extend=True)
        ac.patch(ones * 5, offset=(5,), extend=True)
        ac.patch(ones * 6, offset=(6,), extend=True)
        numpy.testing.assert_equal(ac[5:6], ones * 5)
        numpy.testing.assert_equal(ac[6:7], ones * 6)
        numpy.testing.assert_equal(ac[7:8], ones * 7)

        # Offset given as an int is acceptable.
        ac.patch(ones * 8, offset=8, extend=True)
        numpy.testing.assert_equal(ac[8:9], ones * 8)

        # Data type must match.
        with pytest.raises(ValueError):
            ac.patch(ones.astype("uint8"), offset=9, extend=True)


def test_patch_array_with_partial_last_chunk(tree):
    "Patch an array whose shape is not a whole number of chunks."
    with Context.from_app(
        build_app(tree, validation_registry=validation_registry)
    ) as context:
        client = from_context(context)

        a = numpy.arange(10)
        ac = client.write_array(dask.array.from_array(a, chunks=3))
        assert ac.chunks == ((3, 3, 3, 1),)

        # Writing past the end without extend=True is refused.
        with pytest.raises(Conflicts):
            ac.patch(numpy.array([10, 11]), offset=(10,))
        numpy.testing.assert_equal(ac.read(), a)

        # Extending by one element grows the array by one element.
        ac.patch(numpy.array([10]), offset=(10,), extend=True)
        assert ac.shape == (11,)
        assert ac.chunks == ((3, 3, 3, 2),)
        numpy.testing.assert_equal(ac.read(), numpy.arange(11))

        ac.patch(numpy.array([11, 12]), offset=(11,), extend=True)
        assert ac.shape == (13,)
        numpy.testing.assert_equal(ac.read(), numpy.arange(13))


def test_write_table_full(tree):
    with Context.from_app(
        build_app(tree, validation_registry=validation_registry)
    ) as context:
        client = from_context(context)

        data = {f"Column{i}": (1 + i) * numpy.ones(5) for i in range(5)}
        df = pandas.DataFrame(data)
        metadata = {"scan_id": 1, "method": "A"}
        specs = [Spec("SomeSpec")]

        with record_history() as history:
            client.write_table(df, metadata=metadata, specs=specs)
        # one request for metadata, one for data
        assert len(history.requests) == 1 + 1

        results = client.search(Key("scan_id") == 1)
        result = results.values().first()
        result_dataframe = result.read()

        pandas.testing.assert_frame_equal(result_dataframe, df)
        assert result.metadata == metadata
        assert result.specs == specs

        # A string column is `object` in the structure's meta (from the Arrow
        # schema) but may be sent as `string` by the server (dask reads
        # Parquet that way); reading a partition must not fail on that.
        df = pandas.DataFrame({"number": [1.0, 2.0], "label": ["x", "y"]})
        client.write_table(df, key="strings")
        for structure_clients in ["numpy", "dask"]:
            node = from_context(context, structure_clients=structure_clients)["strings"]
            partition = node.read_partition(0)
            if structure_clients == "dask":
                partition = partition.compute()
            assert list(partition["label"]) == ["x", "y"]
            with pytest.raises(IndexError):
                node.read_partition(1)


@pytest.mark.parametrize(
    "column_name, table_name",
    [
        (
            "column_name_that_exceeds_the_sixty_three_byte_sql_identifier_limit",
            None,
        ),
        ("1invalid_start", None),
        ('invalid"name', None),
        ("valid_column", "select"),
    ],
)
def test_invalid_sql_identifier_does_not_create_catalog_node(
    tree, column_name, table_name
):
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        key = "invalid_sql_identifier"
        schema = pyarrow.schema([pyarrow.field(column_name, pyarrow.int64())])

        with fail_with_status_code(HTTP_422_UNPROCESSABLE_CONTENT):
            client.create_appendable_table(schema, key=key, table_name=table_name)

        assert key not in client
        client.create_appendable_table(
            pyarrow.schema([pyarrow.field("valid_column", pyarrow.int64())]), key=key
        )
        assert key in client


@pytest.mark.parametrize("storage", ["file", "object"])
def test_write_table_partitioned(storage, tmpdir, tmp_s3_bucket):
    "A table in Parquet is written, read by partition and by column, and deleted."
    if storage == "file":
        tree = in_memory(writable_storage=[ensure_uri(tmpdir / "data")])
    elif tmp_s3_bucket:
        tree = in_memory(writable_storage=[s3_storage(tmp_s3_bucket)])
    else:
        pytest.skip("No object storage is available.")
    with Context.from_app(
        build_app(tree, validation_registry=validation_registry)
    ) as context:
        client = from_context(context)

        data = {f"Column{i}": (1 + i) * numpy.ones(10) for i in range(5)}
        df = pandas.DataFrame(data)
        ddf = dask.dataframe.from_pandas(df, npartitions=3)
        metadata = {"scan_id": 1, "method": "A"}
        specs = [Spec("SomeSpec")]

        with record_history() as history:
            client.write_table(ddf, metadata=metadata, specs=specs)
        # one request for metadata, multiple for data
        assert len(history.requests) == 1 + 3

        results = client.search(Key("scan_id") == 1)
        result = results.values().first()
        result_dataframe = result.read()

        pandas.testing.assert_frame_equal(result_dataframe, df)
        assert result.metadata == metadata
        assert result.specs == specs

        data_uris = [asset.data_uri for asset in result.data_sources()[0].assets]
        assert len(data_uris) == 3
        assert all(size_from_uri(uri) > 0 for uri in data_uris)

        partition = ddf.partitions[1].compute()
        columns = ["Column1", "Column3"]
        assert_frame_equal(result.read_partition(1), partition)
        assert_frame_equal(result.read(columns), df[columns])
        assert_frame_equal(result.read_partition(1, columns), partition[columns])
        numpy.testing.assert_array_equal(result["Column1"].read(), df["Column1"])
        # The Python client refuses a column that is not in the structure.
        for url in [
            result.item["links"]["full"] + "?column=missing",
            result.item["links"]["partition"].format(index=1) + "&column=missing",
        ]:
            response = context.http_client.get(url)
            assert response.status_code == HTTP_400_BAD_REQUEST
            assert response.json()["detail"] == "No such field missing."

        result.delete(external_only=False)
        for uri in data_uris:
            with pytest.raises(FileNotFoundError):
                size_from_uri(uri)


def test_write_table_dict(tree):
    with Context.from_app(
        build_app(tree, validation_registry=validation_registry)
    ) as context:
        client = from_context(context)

        data = {f"Column{i}": (1 + i) * numpy.ones(5) for i in range(5)}
        df = pandas.DataFrame(data)
        metadata = {"scan_id": 1, "method": "A"}
        specs = [Spec("SomeSpec")]

        with record_history() as history:
            client.write_table(data, metadata=metadata, specs=specs)
        # one request for metadata, one for data
        assert len(history.requests) == 1 + 1

        results = client.search(Key("scan_id") == 1)
        result = results.values().first()
        result_dataframe = result.read()

        pandas.testing.assert_frame_equal(result_dataframe, df)
        assert result.metadata == metadata
        assert result.specs == specs


@pytest.mark.parametrize(
    "coo",
    [
        sparse.COO(
            coords=numpy.array([[2, 5]]), data=numpy.array([1.3, 7.5]), shape=(10,)
        ),
        sparse.COO(
            coords=numpy.array([[0, 1], [2, 3]]),
            data=numpy.array([3.8, 4.0]),
            shape=(4, 4),
        ),
    ],
)
def test_write_sparse_full(tree, coo):
    with Context.from_app(
        build_app(tree, validation_registry=validation_registry)
    ) as context:
        client = from_context(context)
        metadata = {"scan_id": 1, "method": "A"}
        specs = [Spec("SomeSpec")]
        with record_history() as history:
            client.write_sparse(
                coords=coo.coords,
                data=coo.data,
                shape=coo.shape,
                metadata=metadata,
                specs=specs,
            )
        # one request for metadata, one for data
        assert len(history.requests) == 1 + 1

        results = client.search(Key("scan_id") == 1)
        result = results.values().first()
        result_array = result.read()

        numpy.testing.assert_equal(result_array.todense(), coo.todense())
        assert result.metadata == metadata
        assert result.specs == specs


def test_write_sparse_chunked(tree):
    with Context.from_app(
        build_app(tree, validation_registry=validation_registry)
    ) as context:
        client = from_context(context)

        metadata = {"scan_id": 1, "method": "A"}
        specs = [Spec("SomeSpec")]
        N = 5
        with record_history() as history:
            x = client.new(
                "sparse",
                [
                    DataSource(
                        structure=COOStructure(
                            shape=(2 * N,),
                            chunks=((N, N),),
                            data_type=BuiltinDtype.from_numpy_dtype(
                                numpy.dtype("float64")
                            ),
                        ),
                        structure_family="sparse",
                    )
                ],
                metadata=metadata,
                specs=specs,
            )
            x.write_block(coords=[[2, 4]], data=[3.1, 2.8], block=(0,))
            x.write_block(coords=[[0, 1]], data=[6.7, 1.2], block=(1,))

        # one request for metadata, multiple for data
        assert len(history.requests) == 1 + 2

        results = client.search(Key("scan_id") == 1)
        result = results.values().first()
        result_array = result.read()
        assert numpy.array_equal(
            result_array.todense(),
            sparse.COO(
                coords=numpy.array([[2, 4, N + 0, N + 1]]),
                data=numpy.array([3.1, 2.8, 6.7, 1.2]),
                shape=(10,),
            ).todense(),
        )

        # numpy.testing.assert_equal(result_array, sparse.COO(coords=[0, 1, ]))
        assert result.metadata == metadata
        assert result.specs == specs


def test_limits(tree):
    "Test various limits on uploaded metadata."

    MAX_ALLOWED_SPECS = 20
    MAX_SPEC_CHARS = 255

    validation_registry = ValidationRegistry()
    for i in range(101):
        validation_registry.register(f"spec{i}", lambda *args, **kwargs: None)
    validation_registry.register("one_too_many", lambda *args, **kwargs: None)
    validation_registry.register("a" * MAX_SPEC_CHARS, lambda *args, **kwargs: None)
    validation_registry.register(
        "a" * (1 + MAX_SPEC_CHARS), lambda *args, **kwargs: None
    )
    with Context.from_app(
        build_app(tree, validation_registry=validation_registry)
    ) as context:
        client = from_context(context)

        # Up to 20 specs are allowed.
        max_allowed_specs = [f"spec{i}" for i in range(MAX_ALLOWED_SPECS)]
        x = client.write_array([1, 2, 3], specs=max_allowed_specs)
        x.update_metadata(specs=max_allowed_specs)  # no-op
        too_many_specs = max_allowed_specs + ["one_too_many"]
        with fail_with_status_code(HTTP_422_UNPROCESSABLE_CONTENT):
            client.write_array([1, 2, 3], specs=too_many_specs)
        with fail_with_status_code(HTTP_422_UNPROCESSABLE_CONTENT):
            x.update_metadata(specs=too_many_specs)

        # Specs cannot repeat.
        has_repeated_spec = ["spec0", "spec1", "spec0"]
        with fail_with_status_code(HTTP_422_UNPROCESSABLE_CONTENT):
            client.write_array([1, 2, 3], specs=has_repeated_spec)
        with fail_with_status_code(HTTP_422_UNPROCESSABLE_CONTENT):
            x.update_metadata(specs=has_repeated_spec)

        # A given spec cannot be too long.
        max_allowed_chars = ["a" * MAX_SPEC_CHARS]
        client.write_array([1, 2, 3], specs=max_allowed_chars)
        too_many_chars = ["a" * (1 + MAX_SPEC_CHARS)]
        with fail_with_status_code(HTTP_422_UNPROCESSABLE_CONTENT):
            client.write_array([1, 2, 3], specs=too_many_chars)
        with fail_with_status_code(HTTP_422_UNPROCESSABLE_CONTENT):
            x.update_metadata(specs=too_many_chars)


def test_metadata_revisions(tree):
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        ac = client.write_array([1, 2, 3], key="revise_me")
        assert len(ac.metadata_revisions[:]) == 0
        # Iteration ends at once; indexing is out of range.
        assert list(ac.metadata_revisions) == []
        with pytest.raises(IndexError):
            ac.metadata_revisions[0]
        ac.update_metadata(metadata={"a": 1})
        assert ac.metadata["a"] == 1
        assert client["revise_me"].metadata["a"] == 1
        assert len(ac.metadata_revisions[:]) == 1
        ac.update_metadata(metadata={"a": 2})
        assert ac.metadata["a"] == 2
        assert client["revise_me"].metadata["a"] == 2
        assert len(ac.metadata_revisions[:]) == 2
        # Iteration yields every revision once, then ends.
        assert [r["revision_number"] for r in ac.metadata_revisions] == [1, 2]
        assert ac.metadata_revisions[1]["revision_number"] == 2
        with pytest.raises(IndexError):
            ac.metadata_revisions[2]
        ac.metadata_revisions.delete_revision(1)
        assert len(ac.metadata_revisions[:]) == 1
        with fail_with_status_code(HTTP_404_NOT_FOUND):
            ac.metadata_revisions.delete_revision(1)


def test_metadata_revisions_count(tree):
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        ac = client.write_array([1, 2, 3], key="paginate_me")
        ac.update_metadata(metadata={"a": 1})
        ac.update_metadata(metadata={"a": 2})
        ac.update_metadata(metadata={"a": 3})
        # `len` reads the total count from the server, which was always 0 before.
        assert len(ac.metadata_revisions) == 3
        # Revisions are returned ordered by revision number.
        revision_numbers = [r["revision_number"] for r in ac.metadata_revisions[:]]
        assert revision_numbers == [1, 2, 3]
        # A bounded slice stops where it says; the server offers a next page.
        assert [r["revision_number"] for r in ac.metadata_revisions[0:2]] == [1, 2]
        assert [r["revision_number"] for r in ac.metadata_revisions[1:]] == [2, 3]


def test_metadata_revisions_count_empty(tree):
    """Cover the empty-page branch of `revisions_with_count`.

    The windowed COUNT emits no rows when the SELECT is empty, so the
    adapter falls back to a plain COUNT query.  Exercise both empty
    cases: (a) a node with zero revisions and (b) a page whose offset is
    past the end of a non-empty revision list.
    """
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)

        # (a) Zero revisions on this node.
        ac = client.write_array([1, 2, 3], key="no_revisions")
        url = ac.uri.replace("/metadata/", "/revisions/")
        page = context.http_client.get(url).json()
        assert page["meta"]["count"] == 0
        assert page["data"] == []
        assert page["links"]["next"] is None

        # (b) Offset past the end of a node that does have revisions.
        ac = client.write_array([1, 2, 3], key="past_end")
        ac.update_metadata(metadata={"a": 1})
        ac.update_metadata(metadata={"a": 2})
        url = ac.uri.replace("/metadata/", "/revisions/") + "?page[offset]=10"
        page = context.http_client.get(url).json()
        assert page["meta"]["count"] == 2
        assert page["data"] == []
        assert page["links"]["next"] is None


def test_metadata_revisions_pagination(tree):
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        ac = client.write_array([1, 2, 3], key="paginate_revisions")
        ac.update_metadata(metadata={"a": 1})
        ac.update_metadata(metadata={"a": 2})
        ac.update_metadata(metadata={"a": 3})
        # Walk one revision per page via the 'next' links (never generated before
        # #1389) and confirm all three come back, in order, with no overlap.
        url = ac.uri.replace("/metadata/", "/revisions/") + "?page[limit]=1"
        revision_numbers = []
        while url is not None:
            page = context.http_client.get(url).json()
            revision_numbers += [r["revision_number"] for r in page["data"]]
            url = page["links"]["next"]
        assert revision_numbers == [1, 2, 3]


def test_metadata_revisions_slice_multiple_pages(tree):
    # The client fetches an unbounded revisions slice in server-sized pages
    # (100 by default) and accumulates the revisions from all pages into a
    # single flat list of revision records.
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        ac = client.write_array([1, 2, 3], key="paginate_revisions_client")
        num_revisions = 102  # Two server pages: 100 + 2.
        for i in range(num_revisions):
            ac.replace_metadata(metadata={"a": i})
        revisions = ac.metadata_revisions[:]
        assert len(revisions) == num_revisions
        assert all(isinstance(revision, dict) for revision in revisions)
        revision_numbers = [r["revision_number"] for r in revisions]
        assert revision_numbers == list(range(1, num_revisions + 1))


def test_from_context_node_path_include_data_sources(tree):
    # from_context passes include_data_sources through to the initial
    # metadata fetch, so a client pointed directly at a node (via
    # node_path_parts) sees its data sources without an extra refresh.
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        client.write_array([1, 2, 3], key="leaf_with_data_sources")
        leaf = from_context(
            context,
            node_path_parts=["leaf_with_data_sources"],
            include_data_sources=True,
        )
        assert leaf.data_sources()


def test_replace_metadata(tiled_websocket_context):
    context = tiled_websocket_context
    client = from_context(context)

    unique_key = f"revise_me_with_replace_{uuid.uuid4().hex[:8]}"

    # Write the initial data
    ac = client.write_array([1, 2, 3], key=unique_key)

    # Add Websocket Testing
    # Set up subscription using the Subscription class with start=0
    received = []
    received_event = threading.Event()

    def callback(update):
        """Callback to collect received messages."""
        received.append(update)
        if len(received) >= 3:  # 3 updates
            received_event.set()

    # Create subscription for the streaming node with start=0
    subscription = client.subscribe()
    subscription.child_metadata_updated.add_callback(callback)
    # Start the subscription
    with subscription.start_in_thread(start=1):
        # Business Logic
        assert len(ac.metadata_revisions[:]) == 0
        ac.replace_metadata(metadata={"a": 1})  # update #1
        assert ac.metadata["a"] == 1
        assert client[unique_key].metadata["a"] == 1
        assert len(ac.metadata_revisions[:]) == 1
        ac.replace_metadata(metadata={"a": 2})  # update #2
        assert ac.metadata["a"] == 2
        assert client[unique_key].metadata["a"] == 2
        assert len(ac.metadata_revisions[:]) == 2
        ac.metadata_revisions.delete_revision(1)
        assert len(ac.metadata_revisions[:]) == 1
        with fail_with_status_code(HTTP_404_NOT_FOUND):
            ac.metadata_revisions.delete_revision(1)
        ac.replace_metadata(metadata={"3": 1}, drop_revision=True)  # update #3
        # Wait for all messages to be received
        assert received_event.wait(timeout=5.0), "Timeout waiting for messages"


@pytest.mark.parametrize(
    "tested_metadata", ["test", ["test1", "test2"], 1, [1, 2], 1.2, True, (1, 2), {1}]
)
def test_invalid_metadata(metadata_client, tested_metadata):
    with pytest.raises(ValueError):
        metadata_client["invalid_check"].update_metadata(metadata=tested_metadata)


def test_valid_update_metadata(tree):
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        client.write_array([1, 2, 3], key="valid_check")

        client["valid_check"].update_metadata(metadata={"a": 1, "b": 2})
        assert client["valid_check"].metadata == {"a": 1, "b": 2}

        d1 = {"a": 1}
        d2 = {"b": 2}
        d = collections.ChainMap(d1, d2)
        client["valid_check"].update_metadata(metadata=d)
        assert client["valid_check"].metadata == d


def test_drop_revision(tree):
    key = "test_drop_revision"
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        # Set metadata color=blue.
        ac = client.write_array([1, 2, 3], metadata={"color": "blue"}, key=key)
        assert ac.metadata["color"] == "blue"
        assert client[key].metadata["color"] == "blue"
        assert len(ac.metadata_revisions[:]) == 0
        # Update metadata to color=red, but drop revision.
        ac.update_metadata(metadata={"color": "red"}, drop_revision=True)
        # Metadata is updated; no revision is saved.
        assert ac.metadata["color"] == "red"
        assert client[key].metadata["color"] == "red"
        assert len(ac.metadata_revisions) == 0


def test_merge_patching(tree):
    "Test merge patching of metadata and specs"
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        ac = client.write_array([1, 2, 3], metadata={"a": 0, "b": 2}, specs=["spec1"])
        ac.patch_metadata(
            metadata_patch={"a": 1, "c": 3}, content_type=patch_mimetypes.MERGE_PATCH
        )
        assert dict(ac.metadata) == {"a": 1, "b": 2, "c": 3}
        assert ac.specs[0].name == "spec1"
        ac.patch_metadata(
            specs_patch=["spec2"], content_type=patch_mimetypes.MERGE_PATCH
        )
        assert [x.name for x in ac.specs] == ["spec2"]


def test_json_patching(tree):
    "Test json patching of metadata and specs"

    validation_registry = ValidationRegistry()

    for i in range(10):
        validation_registry.register(f"spec{i}", lambda *args, **kwargs: None)

    with Context.from_app(
        build_app(tree, validation_registry=validation_registry)
    ) as context:
        client = from_context(context)
        ac = client.write_array([1, 2, 3], metadata={"a": 0, "b": 2}, specs=["spec1"])
        ac.patch_metadata(
            metadata_patch=[
                {"op": "add", "path": "/c", "value": 3},
                {"op": "replace", "path": "/a", "value": 1},
            ],
            content_type=patch_mimetypes.JSON_PATCH,
        )
        assert dict(ac.metadata) == {"a": 1, "b": 2, "c": 3}
        assert ac.specs[0].name == "spec1"
        ac.patch_metadata(
            specs_patch=[{"op": "add", "path": "/1", "value": "spec2"}],
            content_type=patch_mimetypes.JSON_PATCH,
        )
        assert [x.name for x in ac.specs] == ["spec1", "spec2"]


def test_metadata_with_unsafe_objects(tree):
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        ac = client.write_array(
            [1, 2, 3],
            metadata={"date": datetime.now(), "array": numpy.array([1, 2, 3])},
            key="x",
        )
        # Local copy matches copy fetched from remote.
        assert ac.metadata == client["x"].metadata


@pytest.mark.asyncio
async def test_delete(tree):
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        client.write_array(
            [1, 2, 3],
            metadata={"date": datetime.now(), "array": numpy.array([1, 2, 3])},
            key="delete_me",
        )
        nodes_before_delete = (await tree.context.execute("SELECT * from nodes")).all()
        assert len(nodes_before_delete) == 1 + 1  # +1 for the root node
        data_sources_before_delete = (
            await tree.context.execute("SELECT * from data_sources")
        ).all()
        assert len(data_sources_before_delete) == 1
        assets_before_delete = (
            await tree.context.execute("SELECT * from assets")
        ).all()
        assert len(assets_before_delete) == 1

        # Writing again with the same name fails.
        with fail_with_status_code(HTTP_409_CONFLICT):
            client.write_array(
                [1, 2, 3],
                metadata={"date": datetime.now(), "array": numpy.array([1, 2, 3])},
                key="delete_me",
            )

        with pytest.raises(ClientError):
            client.delete_contents("delete_me")  # Cannot easily delete internal data
        client.delete_contents("delete_me", external_only=False)

        nodes_after_delete = (await tree.context.execute("SELECT * from nodes")).all()
        assert len(nodes_after_delete) == 0 + 1  # the root node should still exist
        data_sources_after_delete = (
            await tree.context.execute("SELECT * from data_sources")
        ).all()
        assert len(data_sources_after_delete) == 0
        assets_after_delete = (await tree.context.execute("SELECT * from assets")).all()
        assert len(assets_after_delete) == 0

        # Writing again with the same name works now.
        client.write_array(
            [1, 2, 3],
            metadata={"date": datetime.now(), "array": numpy.array([1, 2, 3])},
            key="delete_me",
        )


@pytest.mark.asyncio
async def test_delete_non_empty_node(tree):
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        a = client.create_container("a")
        b = a.create_container("b")
        c = b.create_container("c")
        d = c.create_container("d")

        # Cannot delete non-empty nodes
        assert "a" in client
        with fail_with_status_code(HTTP_409_CONFLICT):
            client.delete_contents("a")
        assert "b" in a
        with fail_with_status_code(HTTP_409_CONFLICT):
            a.delete_contents("b")
        assert "c" in b
        with fail_with_status_code(HTTP_409_CONFLICT):
            b.delete_contents("c")
        assert "d" in c
        assert not list(d)  # leaf is empty
        # Delete from the bottom up.
        c.delete_contents("d")
        b.delete_contents("c")
        a.delete_contents("b")
        client.delete_contents("a")


@pytest.mark.asyncio
async def test_write_in_container(tree):
    "Create a container and write a structure into it."
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)

        a = client.create_container("a")
        df = pandas.DataFrame({"a": [1, 2, 3]})
        b = a.write_table(df, key="b")
        b.read()
        a.delete_contents("b", external_only=False)
        client.delete_contents("a")

        a = client.create_container("a")
        arr = numpy.array([1, 2, 3])
        b = a.write_array(arr, key="b")
        b.read()
        a.delete_contents("b", external_only=False)
        client.delete_contents("a")

        a = client.create_container("a")
        coo = sparse.COO(
            coords=numpy.array([[2, 5]]), data=numpy.array([1.3, 7.5]), shape=(10,)
        )
        b = a.write_sparse(coords=coo.coords, data=coo.data, shape=coo.shape, key="b")
        b.read()
        a.delete_contents("b", external_only=False)
        client.delete_contents("a")

        a = client.create_container("a")
        array = awkward.Array(
            [
                [{"x": 1.1, "y": [1]}, {"x": 2.2, "y": [1, 2]}],
                [],
                [{"x": 3.3, "y": [1, 2, 3]}],
            ]
        )
        b = a.write_awkward(array, key="b")
        b.read()
        a.delete_contents("b", external_only=False)
        client.delete_contents("a")


@pytest.mark.asyncio
async def test_bytes_in_metadata(tree):
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        client.create_container("a", metadata={"test": b"raw_bytes"})
        value = client["a"].metadata["test"]
        assert value.startswith("data:application/octet-stream;base64,")
        label, encoded = value.split(",", 1)
        assert base64.b64decode(encoded) == b"raw_bytes"


@pytest.mark.asyncio
async def test_container_export(tree, buffer):
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)

        a = client.create_container("a")
        a.write_array([1, 2, 3], key="b")
        client.export(buffer, format="application/json")


@pytest.mark.parametrize("media_type", ["application/json", "application/json-seq"])
def test_table_bytes_column_json_export(tree, buffer, media_type):
    "Binary columns are decoded to text so they can be JSON-serialized."
    # b"\xff\xfe" is not valid UTF-8; it exercises the latin-1 fallback.
    df = pandas.DataFrame(
        {
            "label": [b"abc", "café".encode(), b"\xff\xfe"],
            "n": [1, 2, 3],
        }
    )
    expected = ["abc", "café", b"\xff\xfe".decode("latin-1")]
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        client.write_table(df, key="t")
        client["t"].export(buffer, format=media_type)
        payload = buffer.getvalue().decode("utf-8")

    if media_type == "application/json":
        assert json.loads(payload)["label"] == expected
    else:
        rows = [
            json.loads(record) for record in payload.split("\x1e") if record.strip()
        ]
        assert [row["label"] for row in rows] == expected


@pytest.mark.parametrize(
    "method, route",
    [
        ("put", "array/full/{array}"),
        ("put", "array/block/{array}?block=0"),
        ("patch", "array/full/{array}?offset=0&shape=3"),
        ("put", "table/full/{table}"),
        ("put", "table/partition/{table}?partition=0"),
        ("patch", "table/partition/{table}?partition=0"),
    ],
)
@pytest.mark.parametrize(
    "content_type", [None, "application/x-does-not-exist"], ids=["missing", "unknown"]
)
def test_write_with_unsupported_content_type(tree, method, route, content_type):
    "A body of a media type that cannot be deserialized gets 415, not 500."
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        client.write_array([1, 2, 3], key="array")
        client.write_table(pandas.DataFrame({"a": [1]}), key="table")
        url = "/api/v1/" + route.format(array="array", table="table")
        headers = {} if content_type is None else {"Content-Type": content_type}

        response = client.context.http_client.request(
            method, url, content=b"x", headers=headers
        )

        assert response.status_code == HTTP_415_UNSUPPORTED_MEDIA_TYPE
        detail = response.json()["detail"]
        assert "application/octet-stream" in detail or "text/csv" in detail


def test_write_with_content_type_parameters(tree):
    "Parameters of the media type, such as a charset, do not matter."
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        node = client.write_array(numpy.zeros(3, dtype="i8"), key="x")
        array = numpy.arange(3, dtype="i8")

        response = client.context.http_client.put(
            "/api/v1/array/full/x",
            content=array.tobytes(),
            headers={"Content-Type": "application/octet-stream; charset=binary"},
        )

        assert response.status_code == HTTP_200_OK
        numpy.testing.assert_array_equal(node.read(), array)


def test_write_with_specified_mimetype(tree):
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context, include_data_sources=True)
        df = pandas.DataFrame({"A": [1, 2, 3], "B": [4, 5, 6]})
        structure = TableStructure.from_pandas(df)

        for mimetype in [
            PARQUET_MIMETYPE,
            "text/csv",
            APACHE_ARROW_FILE_MIME_TYPE,
        ]:
            x = client.new(
                "table",
                [
                    DataSource(
                        structure_family=StructureFamily.table,
                        structure=structure,
                        mimetype=mimetype,
                    ),
                ],
            )
            x.write_partition(0, df)
            assert_frame_equal(x.read(), df, check_dtype=False)
            x.write(df + 1)
            assert_frame_equal(x.read(), df + 1, check_dtype=False)
            x.refresh()
            assert x.data_sources()[0].mimetype == mimetype

        # Specifying unsupported mimetype raises expected error.
        with fail_with_status_code(HTTP_415_UNSUPPORTED_MEDIA_TYPE):
            client.new(
                "table",
                [
                    DataSource(
                        structure_family=StructureFamily.table,
                        structure=structure,
                        mimetype="application/x-does-not-exist",
                    ),
                ],
            )


def test_append_partition_to_table_whose_storage_cannot_append(tree):
    "The default table storage holds whole partitions; appending gets 405."
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        df = pandas.DataFrame({"a": [1, 2]})
        node = client.write_table(df, key="x")

        with fail_with_status_code(HTTP_405_METHOD_NOT_ALLOWED):
            node.append_partition(0, df)
        assert node.read().equals(df)


@pytest.mark.parametrize(
    "orig_file, file_to_append, expected_file",
    [
        (
            {"A": [1, 2, 3], "B": [4, 5, 6]},
            {"A": [11, 12, 13], "B": [14, 15, 16]},
            {"A": [1, 2, 3, 11, 12, 13], "B": [4, 5, 6, 14, 15, 16]},
        ),
        (
            {"A": [1.2, 2.5, 3.7], "B": [4.6, 5.8, 6.9]},
            {"A": [11.2, 12.5, 13.7], "B": [14.6, 15.8, 16.9]},
            {
                "A": [1.2, 2.5, 3.7, 11.2, 12.5, 13.7],
                "B": [4.6, 5.8, 6.9, 14.6, 15.8, 16.9],
            },
        ),
        (
            {"C": ["x", "y"], "D": ["a", "b"]},
            {"C": ["xx", "yy", "zz"], "D": ["aa", "bb", "cc"]},
            {"C": ["x", "y", "xx", "yy", "zz"], "D": ["a", "b", "aa", "bb", "cc"]},
        ),
    ],
)
@pytest.mark.parametrize("storage", ["sql", "csv"])
def test_append_partition(
    tree: CatalogContainerAdapter,
    orig_file: dict,
    file_to_append: dict,
    expected_file: dict,
    storage: str,
):
    "Rows are appended by column name, to a table in SQL storage or in a CSV file."
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context, include_data_sources=True)
        orig_table = pyarrow.Table.from_pydict(orig_file)
        table_to_append = pyarrow.Table.from_pydict(file_to_append)

        if storage == "sql":
            x = client.create_appendable_table(orig_table.schema, key="x")
        else:
            x = client.new(
                "table",
                [
                    DataSource(
                        structure_family=StructureFamily.table,
                        structure=TableStructure.from_pandas(orig_table.to_pandas()),
                        mimetype="text/csv",
                    )
                ],
                key="x",
            )
        x.append_partition(0, orig_table)
        # The columns of the appended rows come in another order.
        x.append_partition(
            0, table_to_append.select(reversed(table_to_append.column_names))
        )
        assert_frame_equal(x.read(), pandas.DataFrame(expected_file), check_dtype=False)
        # Other columns are refused.
        other = pyarrow.Table.from_pydict({"other": [1]})
        with fail_with_status_code(HTTP_422_UNPROCESSABLE_CONTENT):
            x.append_partition(0, other)
        if storage == "sql":
            # So are values that the columns' types cannot hold.
            nested = pyarrow.Table.from_pydict(
                {name: [[1, 2]] for name in orig_table.column_names}
            )
            with fail_with_status_code(HTTP_422_UNPROCESSABLE_CONTENT):
                x.append_partition(0, nested)
        assert_frame_equal(x.read(), pandas.DataFrame(expected_file), check_dtype=False)


@pytest.mark.parametrize(
    "table_name, valid",
    [
        (None, True),
        ("valid_table_name", True),
        ("_invalid_table_name", False),
        ("invalid-table-name", False),
        ("UPPERCASE_TABLE_NAME", False),
        ("", False),
    ],
)
def test_create_table_with_custom_name(
    tree: CatalogContainerAdapter,
    table_name: str,
    valid: bool,
):
    table = pyarrow.Table.from_arrays([[1, 2, 3]], ["column_name"])
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context, include_data_sources=True)
        if not valid:
            with fail_with_status_code(HTTP_422_UNPROCESSABLE_CONTENT):
                client.create_appendable_table(table.schema, table_name=table_name)
        else:
            x = client.create_appendable_table(table.schema, table_name=table_name)
            x.append_partition(0, table)
            assert x.read()["column_name"].to_list() == [1, 2, 3]


def test_deprecated_argument_order_raises_warning(tree: CatalogContainerAdapter):
    table = pyarrow.Table.from_arrays([[1, 2, 3]], ["column_name"])
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context, include_data_sources=True)

        # Writable table
        df = pandas.DataFrame({"A": [1, 2, 3], "B": [4, 5, 6]})
        structure = TableStructure.from_pandas(df)

        for mimetype in [
            PARQUET_MIMETYPE,
            "text/csv",
            APACHE_ARROW_FILE_MIME_TYPE,
        ]:
            x = client.new(
                "table",
                [
                    DataSource(
                        structure_family=StructureFamily.table,
                        structure=structure,
                        mimetype=mimetype,
                    ),
                ],
            )
            with pytest.warns(DeprecationWarning, match=r"The order of arguments"):
                x.write_partition(df, 0)  # this argument order is deprecated
            x.refresh()
            assert x.read() is not None

        # Appendable table
        x = client.create_appendable_table(table.schema)
        with pytest.warns(DeprecationWarning, match=r"The order of arguments"):
            x.append_partition(table, 0)  # this argument order is deprecated
        assert x.read() is not None


# Tests for retried non-idempotent write requests


class LoseResponseOnce(httpx.BaseTransport):
    """Simulate a lost response: the first request matching (method,
    url_substring) is forwarded to the wrapped transport -- so the server fully
    processes it -- but a ReadTimeout is raised to the caller. Subsequent
    requests pass through unmodified."""

    def __init__(self, wrapped, method="POST", url_substring="/metadata/"):
        self._wrapped = wrapped
        self._method = method
        self._url_substring = url_substring
        self.tripped = False

    def handle_request(self, request):
        response = self._wrapped.handle_request(request)
        if (
            not self.tripped
            and request.method == self._method
            and self._url_substring in str(request.url)
        ):
            self.tripped = True
            raise httpx.ReadTimeout("Simulated lost response", request=request)
        return response


class FailBeforeSendOnce(httpx.BaseTransport):
    """Simulate a connect-phase failure: the first request matching (method,
    url_substring) raises ConnectError WITHOUT being forwarded -- the server
    never sees it. Subsequent requests pass through unmodified."""

    def __init__(self, wrapped, method="POST", url_substring="/metadata/"):
        self._wrapped = wrapped
        self._method = method
        self._url_substring = url_substring
        self.tripped = False

    def handle_request(self, request):
        if (
            not self.tripped
            and request.method == self._method
            and self._url_substring in str(request.url)
        ):
            self.tripped = True
            raise httpx.ConnectError("Simulated connection failure", request=request)
        return self._wrapped.handle_request(request)


@pytest.fixture
def retries_enabled():
    """Enable stamina retries (disabled globally in conftest) without backoff."""
    stamina.set_active(True)
    try:
        with stamina.set_testing(True, attempts=3):
            yield
    finally:
        stamina.set_active(False)


def _wrap_transport(client, transport_cls, **kwargs):
    transport = transport_cls(client.context.http_client._transport, **kwargs)
    client.context.http_client._transport = transport
    return transport


@pytest.mark.parametrize(
    "kind, key",
    [("container", "x"), ("array", "x"), ("container", None)],
    ids=["container", "array", "auto-key"],
)
def test_retried_create_adopts_own_node(tree, retries_enabled, kind, key):
    """A retried create whose first attempt succeeded server-side (lost
    response) is adopted instead of raising 409 -- also when no key was
    supplied, because the client generates the key before the first attempt so
    all retries share it (no duplicate node under a second server-generated
    key). Metadata with numpy types checks that the match uses the same JSON
    normalization as the create."""
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        transport = _wrap_transport(client, LoseResponseOnce)

        metadata = {"count": numpy.int64(3), "vals": numpy.arange(2)}
        specs = [Spec("SomeSpec")]
        if kind == "container":
            node = client.create_container(key=key, metadata=metadata, specs=specs)
        else:
            node = client.write_array(
                numpy.arange(10), key=key, metadata=metadata, specs=specs
            )

        assert transport.tripped  # The simulated lost response did happen
        created_key = node.item["id"]
        if key is not None:
            assert created_key == key
        assert created_key in client
        assert len(list(client)) == 1  # one node total: no duplicate from the retry
        assert node.metadata["count"] == 3  # numpy types normalized to JSON
        assert node.metadata["vals"] == [0, 1]
        assert [spec.name for spec in node.specs] == ["SomeSpec"]

        # The adopted node is fully usable.
        if kind == "container":
            node.create_container(key="child")
            assert "child" in client[created_key]
        else:
            numpy.testing.assert_array_equal(node.read(), numpy.arange(10))


@pytest.mark.parametrize(
    "lossy, precreate_kind, precreate_kwargs, attempt_kwargs",
    [
        # A clean first-attempt 409 (no lost response) must raise as before.
        (False, "container", {}, {}),
        # After a lost response, a 409 for a non-matching node is a genuine
        # key collision and must raise: different structure family, ...
        (True, "array", {}, {}),
        # ... different specs, ...
        (
            True,
            "container",
            {"specs": [Spec("SpecA")]},
            {"specs": [Spec("SpecB")]},
        ),
        # ... or different metadata.
        (True, "container", {"metadata": {"a": 1}}, {"metadata": {"a": 2}}),
    ],
    ids=["clean-conflict", "family-mismatch", "specs-mismatch", "metadata-mismatch"],
)
def test_retried_create_conflict_not_adopted(
    tree, retries_enabled, lossy, precreate_kind, precreate_kwargs, attempt_kwargs
):
    "409 Conflicts that can not be positively matched to our own create raise."
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        if precreate_kind == "container":
            client.create_container(key="x", **precreate_kwargs)
        else:
            client.write_array(numpy.arange(5), key="x", **precreate_kwargs)

        if lossy:
            _wrap_transport(client, LoseResponseOnce)
        with pytest.raises(ClientError) as info:
            client.create_container(key="x", **attempt_kwargs)
        assert info.value.response.status_code == httpx.codes.CONFLICT


@pytest.mark.parametrize(
    "transport_cls, expect_raise",
    [(LoseResponseOnce, True), (FailBeforeSendOnce, False)],
    ids=["maybe-processed-raises", "unsent-retried"],
)
def test_json_patch_metadata_retry_policy(
    tree, retries_enabled, transport_cls, expect_raise
):
    """A JSON Patch may append to a list, which is not idempotent, so it follows
    the same policy as appending rows: a request that may have been processed
    raises, one that was never sent is retried. Either way the element is
    appended exactly once."""
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        ac = client.write_array([1, 2, 3], metadata={"items": [1]}, key="x")

        transport = _wrap_transport(
            client, transport_cls, method="PATCH", url_substring="/metadata/x"
        )
        patch = [{"op": "add", "path": "/items/-", "value": 2}]

        if expect_raise:
            with pytest.raises(httpx.ReadTimeout):
                ac.patch_metadata(
                    metadata_patch=patch, content_type=patch_mimetypes.JSON_PATCH
                )
        else:
            ac.patch_metadata(
                metadata_patch=patch, content_type=patch_mimetypes.JSON_PATCH
            )
        assert transport.tripped

        assert client["x"].metadata["items"] == [1, 2]


@pytest.mark.parametrize(
    "transport_cls, expect_raise",
    [(LoseResponseOnce, True), (FailBeforeSendOnce, False)],
    ids=["maybe-processed-raises", "unsent-retried"],
)
def test_append_partition_retry_policy(
    tree, retries_enabled, transport_cls, expect_raise
):
    """Appending rows is not idempotent, so an append whose request may have
    been processed (lost response) raises instead of retrying (a retry would
    duplicate the rows), while a connect-phase failure (request never sent) is
    retried transparently. Either way the rows appear exactly once."""
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        schema = pyarrow.schema([("x", pyarrow.int64()), ("y", pyarrow.float64())])
        df_client = client.create_appendable_table(schema=schema, key="t")
        table = pyarrow.Table.from_pydict({"x": [1, 2, 3], "y": [1.0, 2.0, 3.0]})

        transport = _wrap_transport(
            client, transport_cls, method="PATCH", url_substring="/table/partition/"
        )

        if expect_raise:
            with pytest.raises(httpx.ReadTimeout):
                df_client.append_partition(0, table)
        else:
            df_client.append_partition(0, table)
        assert transport.tripped

        # In both cases the server applied the append exactly once.
        result = client["t"].read()
        assert len(result) == 3
        assert list(result["x"]) == [1, 2, 3]
