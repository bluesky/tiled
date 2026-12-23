import asyncio
import collections
import os
import random
import string
import subprocess
import sys
import time
from contextlib import closing
from dataclasses import asdict
from pathlib import Path
from typing import cast
from unittest.mock import patch

import dask.array
import h5py
import numpy
import pandas
import pandas.testing
import pyarrow
import pytest
import pytest_asyncio
import sqlalchemy.exc
import tifffile
import xarray
from hypothesis import given, settings
from hypothesis import strategies as st
from sqlalchemy import event, insert, text
from sqlalchemy.dialects import postgresql as postgresql_dialect
from sqlalchemy.dialects import sqlite as sqlite_dialect
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import AsyncAdaptedQueuePool, QueuePool, StaticPool
from starlette.status import HTTP_409_CONFLICT

from tiled.access_control.access_policies import DummyAccessPolicy
from tiled.access_control.caching import (
    CompiledTagsCache,
    compiled_tags_version,
    mark_compiled_tags_changed,
)
from tiled.access_control.protocols import ApprovedAccessTags
from tiled.adapters.csv import CSVAdapter
from tiled.adapters.dataframe import ArrayAdapter
from tiled.adapters.tiff import TiffAdapter
from tiled.adapters.utils import DataNotReadyError, IncompatibleShapeError
from tiled.catalog import in_memory
from tiled.catalog import orm as catalog_orm
from tiled.catalog.adapter import (
    CatalogContainerAdapter,
    WouldDeleteData,
    _access_tags_predicate,
    _resolve_access_tags,
    is_unique_violation,
)
from tiled.catalog.core import access_tag_ids_by_name
from tiled.catalog.explain import record_explanations
from tiled.client import Context, from_context
from tiled.client.register import register
from tiled.client.utils import ClientError
from tiled.client.xarray import write_xarray_dataset
from tiled.graph.store import _resolve_access_tag_ids_for_write
from tiled.ndslice import NDSlice
from tiled.queries import AccessTagsFilter, Eq, Key
from tiled.server.app import build_app, build_app_from_config
from tiled.server.schemas import Asset, DataSource, Management
from tiled.server.utils import filter_for_access
from tiled.storage import SQLStorage, get_storage, parse_storage, sanitize_uri
from tiled.structures.array import ArrayStructure, BuiltinDtype
from tiled.structures.core import StructureFamily
from tiled.utils import Conflicts, ensure_specified_sql_driver, ensure_uri

from .utils import sql_table_exists


@pytest_asyncio.fixture
async def a(catalog_adapter):
    "Raw adapter, not to be used within an app because it is manually started and stopped."
    await catalog_adapter.startup()
    yield catalog_adapter
    await catalog_adapter.shutdown()


@pytest_asyncio.fixture
async def client(catalog_adapter):
    app = build_app(catalog_adapter)
    with Context.from_app(app) as context:
        yield from_context(context)


@pytest.mark.asyncio
async def test_root_node_has_default_access_tags(a):
    access_tags = (
        (
            await a.context.execute(
                "SELECT access_tags.name "
                "FROM access_tags "
                "JOIN node_access_tags_association "
                "ON node_access_tags_association.tag_id = access_tags.id "
                "WHERE node_access_tags_association.node_id = 0"
            )
        )
        .scalars()
        .all()
    )
    assert list(access_tags) == ["public"]


@pytest.mark.asyncio
async def test_new_access_tags_get_rows(a: CatalogContainerAdapter) -> None:
    "Tags a policy approved apply without a pre-existing tag row."
    approved = ApprovedAccessTags(["experiment:1234"])
    x = await a.create_node(
        StructureFamily.container, {}, key="x", access_tags=approved
    )
    assert x.access_tags == {"experiment:1234"}

    y = await a.create_node(
        StructureFamily.container, {}, key="y", access_tags=approved
    )
    assert y.access_tags == {"experiment:1234"}

    await x.replace_metadata(access_tags=ApprovedAccessTags(["experiment:5678"]))
    assert (await a.lookup_adapter(["x"])).access_tags == {"experiment:5678"}

    # Longer than the name column (255).
    with pytest.raises(Exception, match="not defined"):
        await a.create_node(
            StructureFamily.container,
            {},
            key="z",
            access_tags=ApprovedAccessTags(["t" * 256]),
        )

    with pytest.raises(Exception, match="not defined"):
        await a.create_node(
            StructureFamily.container, {}, key="w", access_tags=["experiment:9999"]
        )


def test_policy_approved_tags_get_rows(
    catalog_adapter: CatalogContainerAdapter,
) -> None:
    "The server passes the tags its access policy returned on as approved."
    app = build_app(catalog_adapter, access_policy=DummyAccessPolicy())
    with Context.from_app(app) as context:
        client = from_context(context)
        x = client.create_container("x", access_tags=["experiment:1234"])
        assert x.access_tags == ["experiment:1234"]

        x.replace_metadata(access_tags=["experiment:5678"])
        assert client["x"].access_tags == ["experiment:5678"]


@pytest.mark.asyncio
async def test_known_access_tags_no_insert(a: CatalogContainerAdapter) -> None:
    """
    Writes with existing tags insert no tag rows.

    On PostgreSQL, every INSERT uses up an id, even one ON CONFLICT DO NOTHING
    skips, so a needless insert per write would burn through the ids.
    """
    approved = ApprovedAccessTags(["experiment:1234"])
    x = await a.create_node(
        StructureFamily.container, {}, key="x", access_tags=approved
    )

    # Record the SQL of every statement sent to the database from here on.
    statements = []
    event.listen(
        a.context.engine.sync_engine,
        "before_cursor_execute",
        lambda conn, cursor, statement, *args: statements.append(statement),
    )
    await a.create_node(StructureFamily.container, {}, key="y", access_tags=approved)
    await x.replace_metadata(access_tags=approved)
    assert not [s for s in statements if s.startswith("INSERT INTO access_tags")]


@pytest.mark.asyncio
async def test_is_unique_violation(a):
    "Only a violated UNIQUE constraint is a collision; other integrity errors are not."
    engine = a.context.engine
    async with engine.begin() as connection:
        if engine.dialect.name == "sqlite":
            await connection.execute(text("PRAGMA foreign_keys=ON"))
        failures = {}
        for label, statement in [
            (
                "unique",
                "INSERT INTO access_tags (name, is_public) VALUES ('t', false), ('t', false)",
            ),
            (
                "foreign-key",
                "INSERT INTO node_access_tags_association (node_id, tag_id) "
                "VALUES (999999, 999999)",
            ),
        ]:
            savepoint = await connection.begin_nested()
            with pytest.raises(sqlalchemy.exc.IntegrityError) as info:
                await connection.execute(text(statement))
            await savepoint.rollback()
            failures[label] = info.value
    assert is_unique_violation(failures["unique"])
    assert not is_unique_violation(failures["foreign-key"])


@pytest.mark.asyncio
async def test_nested_node_creation(a):
    await a.create_node(
        key="b",
        metadata={},
        structure_family=StructureFamily.container,
        specs=[],
    )
    b = await a.lookup_adapter(["b"])
    await b.create_node(
        key="c",
        metadata={},
        structure_family=StructureFamily.container,
        specs=[],
    )
    c = await b.lookup_adapter(["c"])
    assert await b.path_segments() == ["b"]
    assert await c.path_segments() == ["b", "c"]
    assert (await a.keys_page(limit=1))[0] == ["b"]
    assert (await b.keys_page(limit=1))[0] == ["c"]
    # smoke test
    await a.items_page(limit=1)
    await b.items_page(limit=1)
    await a.shutdown()


@pytest.mark.asyncio
async def test_sorting(a):
    # Generate lists of letters and numbers, randomly shuffled.
    random_state = random.Random(0)
    ordered_letters = list(string.ascii_lowercase[:10])
    shuffled_letters = list(ordered_letters)
    random_state.shuffle(shuffled_letters)
    shuffled_numbers = [0] * 5 + [1] * 5
    random_state.shuffle(shuffled_numbers)
    assert ordered_letters != shuffled_letters
    assert sorted(shuffled_letters) != shuffled_letters

    for letter, number in zip(shuffled_letters, shuffled_numbers):
        await a.create_node(
            key=letter,
            metadata={"letter": letter, "number": number},
            structure_family=StructureFamily.container,
            specs=[],
        )

    # Default sorting is _not_ ordered.
    default_key_order = (await a.keys_page(limit=10))[0]
    assert default_key_order != ordered_letters
    assert set(default_key_order) == set(ordered_letters)
    # Sorting by ("", -1) gives reversed default order.
    reversed_default_key_order = (await a.sort([("", -1)]).keys_page(limit=10))[0]
    assert reversed_default_key_order == list(reversed(default_key_order))

    # Sort by key.
    assert (await a.sort([("id", 1)]).keys_page(limit=10))[0] == ordered_letters
    # Test again, with items_page.
    assert [
        k for k, v in (await a.sort([("id", 1)]).items_page(limit=10))[0]
    ] == ordered_letters

    # Sort by letter metadata.
    # Use explicit 'metadata.{key}' namespace.
    assert (await a.sort([("metadata.letter", 1)]).keys_page(limit=10))[
        0
    ] == ordered_letters

    # Sort by letter metadata.
    # Use implicit '{key}' (more convenient, and necessary for back-compat).
    assert (await a.sort([("letter", 1)]).keys_page(limit=10))[0] == ordered_letters

    # Sort by number and then by letter.
    # Use explicit 'metadata.{key}' namespace.
    items = await a.sort([("metadata.number", 1), ("metadata.letter", 1)]).items_page(
        limit=10
    )
    items = items[0]
    numbers = [v.metadata()["number"] for k, v in items]
    letters = [v.metadata()["letter"] for k, v in items]
    keys = [k for k, v in items]
    # Numbers are sorted.
    numbers = sorted(numbers)
    # Within each block of numbers, keys and letters are sorted.
    assert sorted(keys[:5]) == keys[:5] == letters[:5]
    assert sorted(keys[5:]) == keys[5:] == letters[5:]


@pytest.mark.asyncio
async def test_search(a):
    for letter, number in zip(string.ascii_lowercase[:5], range(5)):
        await a.create_node(
            key=letter,
            metadata={"letter": letter, "number": number, "x": {"y": {"z": letter}}},
            structure_family=StructureFamily.container,
            specs=[],
        )
    assert "c" in (await a.keys_page(limit=5))[0]
    assert (await a.search(Eq("letter", "c")).keys_page(limit=5))[0] == ["c"]
    assert (await a.search(Eq("number", 2)).keys_page(limit=5))[0] == ["c"]

    # Looking up "d" inside search results should find nothing when
    # "d" is filtered out by a search query first.
    assert await a.lookup_adapter(["d"]) is not None
    with pytest.raises(KeyError):
        await a.search(Eq("letter", "c")).lookup_adapter(["d"])

    # Search on nested key.
    assert (await a.search(Eq("x.y.z", "c")).keys_page(limit=5))[0] == ["c"]
    # Created nested nodes and search on them.
    d = await a.lookup_adapter(["d"])
    for letter, number in zip(string.ascii_lowercase[:5], range(10, 15)):
        await d.create_node(
            key=letter,
            metadata={"letter": letter, "number": number},
            structure_family=StructureFamily.container,
            specs=[],
        )
    assert (await d.search(Eq("letter", "c")).keys_page(limit=5))[0] == ["c"]
    assert (await d.search(Eq("number", 12)).keys_page(limit=5))[0] == ["c"]


@pytest.mark.asyncio
async def test_metadata_index_is_used(example_data_adapter):
    a = example_data_adapter  # for succinctness below
    # Check that an index is used by inspecting the content of an 'EXPLAIN ...'
    # query. The exact content is intended for humans and is not an API, but we
    # can coarsely check that the index of interest is mentioned.
    # On PostgreSQL, metadata equality is compiled to a JSONB containment
    # (metadata @> {...}) served by the 'ix_nodes_metadata' GIN index. SQLite
    # has no GIN and uses the B-tree index on 'parent' plus a row filter.
    dialect = a.context.engine.url.get_dialect().name
    if dialect == "postgresql":
        expected_index = "ix_nodes_metadata"
    else:
        expected_index = "nodes_parent"  # B-tree index on parent (name varies by Alembic/SQLite version)
    await a.startup()
    with record_explanations() as e:
        results = await a.search(Key("number_as_string") == "3").keys_page(limit=5)
        assert len(results[0]) == 1
        assert expected_index in str(e)
    with record_explanations() as e:
        results = await a.search(Key("number") == 3).keys_page(limit=5)
        assert len(results[0]) == 1
        assert expected_index in str(e)
    with record_explanations() as e:
        results = await a.search(Key("bool") == False).keys_page(limit=5)  # noqa: E712
        assert len(results[0]) == 1
        assert expected_index in str(e)
    with record_explanations() as e:
        results = await a.search(Key("nested.number_as_string") == "3").keys_page(
            limit=5
        )
        assert len(results[0]) == 1
        assert expected_index in str(e)
    with record_explanations() as e:
        results = await a.search(Key("nested.number") == 3).keys_page(limit=5)
        assert len(results[0]) == 1
        assert expected_index in str(e)
    with record_explanations() as e:
        results = await a.search(Key("nested.bool") == False).keys_page(  # noqa: E712
            limit=5
        )
        assert len(results[0]) == 1
        assert expected_index in str(e)
    await a.shutdown()


@pytest.mark.asyncio
async def test_write_array_external(a, tmpdir):
    arr = numpy.ones((5, 3))
    filepath = str(tmpdir / "file.tiff")
    data_uri = ensure_uri(filepath)
    tifffile.imwrite(filepath, arr)
    ad = TiffAdapter(data_uri)
    structure = asdict(ad.structure())
    await a.create_node(
        key="x",
        structure_family="array",
        metadata={},
        data_sources=[
            DataSource(
                structure_family="array",
                mimetype="image/tiff",
                structure=structure,
                parameters={},
                properties={"chunks": structure["chunks"]},  # Optional property
                management="external",
                assets=[
                    Asset(
                        parameter="data_uri",
                        num=None,
                        data_uri=str(data_uri),
                        is_directory=False,
                    )
                ],
            )
        ],
    )
    x = await a.lookup_adapter(["x"])
    assert numpy.array_equal(await x.read(), arr)
    assert (await x.data_sources())[0].properties == {"chunks": [[5], [3]]}


# A reshaped file sequence: K = P*Q*R files, each an M x N image, whose data
# source structure declares the logical shape (P, Q, R, M, N). The catalog's
# lazy per-frame path must map an arbitrary (possibly strided, ellipsis-bearing)
# slice on that 5-D shape back to exactly the file indices it touches.
_RESHAPE_P, _RESHAPE_Q, _RESHAPE_R, _RESHAPE_M, _RESHAPE_N = 2, 3, 4, 5, 7


@pytest.mark.parametrize(
    "slice_input",
    [
        Ellipsis,  # full read -> every file
        1,  # single leftmost index
        (slice(0, 2), 1, slice(0, 4, 2)),  # strided along the R (stacking) axis
        (slice(None), slice(1, 3), slice(0, 4, 2), Ellipsis, slice(0, 4)),
        (Ellipsis, 0, 0, 0),
        (0, Ellipsis, slice(0, 3)),
        (slice(0, 2), slice(0, 3), slice(1, 4, 2)),
        (slice(0, 1), slice(0, 2), slice(0, 2), slice(0, 2), slice(0, 3)),
    ],
)
@pytest.mark.parametrize(
    "mimetype", ["multipart/related;type=image/tiff", "application/x-hdf5"]
)
@pytest.mark.asyncio
async def test_lazy_reshaped_sequence_selects_correct_assets(
    tmpdir, slice_input, mimetype
):
    """The lazy per-frame path resolves exactly the assets a reshaped-sequence
    slice needs, and reads back data identical to the eager reference.

    Files are stored MxN but the structure declares (P, Q, R, M, N); this
    exercises the reshape branch of `file_indices_for_slice`/`read` for
    complex slices (strides, ellipsis, integer index reduction). The same
    holds for a sequence of HDF5 files, each with one frame in a dataset.
    """
    P, Q, R, M, N = _RESHAPE_P, _RESHAPE_Q, _RESHAPE_R, _RESHAPE_M, _RESHAPE_N
    K = P * Q * R

    # Distinct data per file so any mis-selection surfaces as a value mismatch.
    rng = numpy.random.default_rng(0)
    frames = [rng.integers(0, 255, size=(M, N), dtype="uint8") for _ in range(K)]
    data_uris = []
    for i, frame in enumerate(frames):
        if mimetype == "application/x-hdf5":
            filepath = Path(tmpdir) / f"frame{i:05}.h5"
            with h5py.File(filepath, "w") as file:
                file["x"] = frame[None]
        else:
            filepath = Path(tmpdir) / f"frame{i:05}.tif"
            tifffile.imwrite(str(filepath), frame)
        data_uris.append(ensure_uri(str(filepath)))

    # Eager references, computed independently of the adapter's own logic.
    full = numpy.stack(frames).reshape(P, Q, R, M, N)
    # A cube whose value at (p, q, r, :, :) is the flat file index; slicing it
    # the same way tells us exactly which files a given slice depends on.
    idx_cube = numpy.broadcast_to(
        numpy.arange(K).reshape(P, Q, R, 1, 1), (P, Q, R, M, N)
    )

    struct = ArrayStructure(
        shape=(P, Q, R, M, N),
        chunks=((1,) * P, (1,) * Q, (1,) * R, (M,), (N,)),
        data_type=BuiltinDtype.from_numpy_dtype(numpy.dtype("uint8")),
    )
    # `properties["chunks"]` carries the *pre-reshape* (stacked) chunk layout:
    # K single-file chunks along the stacking axis, then the per-file M, N dims.
    pre_reshape_chunks = [[1] * K, [M], [N]]

    adapter = in_memory(readable_storage=[tmpdir])
    await adapter.startup()
    try:
        await adapter.create_node(
            key="seq",
            structure_family="array",
            metadata={},
            data_sources=[
                DataSource(
                    structure_family="array",
                    mimetype=mimetype,
                    structure=asdict(struct),
                    parameters=(
                        {"dataset": "x"} if mimetype == "application/x-hdf5" else {}
                    ),
                    properties={"chunks": pre_reshape_chunks},
                    management="external",
                    assets=[
                        Asset(
                            parameter="data_uris",
                            num=i,
                            data_uri=data_uri,
                            is_directory=False,
                        )
                        for i, data_uri in enumerate(data_uris)
                    ],
                )
            ],
        )
        x = await adapter.lookup_adapter(["seq"])

        reference = full[slice_input]
        expected_indices = set(numpy.unique(idx_cube[slice_input]).tolist())

        # The lazy adapter must be used (not a fallback) and must be given
        # exactly the files this slice touches -- no more, no fewer.
        # It is built in a worker thread: that may take long for an array of many chunks.
        adapter_cls = adapter.context.adapters_by_mimetype[mimetype]
        build = adapter_cls.from_catalog

        def off_event_loop(*args, **kwargs):
            with pytest.raises(RuntimeError):
                asyncio.get_running_loop()
            return build(*args, **kwargs)

        with patch.object(
            adapter_cls, "from_catalog", side_effect=off_event_loop
        ) as from_catalog:
            lazy = await x._get_lazy_adapter(slice=slice_input)
        assert lazy is not None
        resolved_indices = {
            i
            for i, uri in enumerate(from_catalog.call_args.kwargs["data_uris"])
            if uri is not None
        }
        assert resolved_indices == expected_indices

        # And a full read through the catalog returns the correct data.
        result = await x.read(slice=NDSlice(slice_input))
        numpy.testing.assert_array_equal(result, reference)
    finally:
        await adapter.shutdown()


@pytest.mark.parametrize("num_offset", [1, 5])
@pytest.mark.asyncio
async def test_lazy_sequence_tolerates_num_offset(tmpdir, num_offset):
    """The lazy path maps stacking rank to `num - offset`, so a contiguous run of
    `num`s starting at any offset (e.g. 1-based numbering) resolves the same
    files as 0-based numbering. Only the offset shifts; the dense stacking order
    (and thus the eager reference) is unchanged.
    """
    P, Q, R, M, N = _RESHAPE_P, _RESHAPE_Q, _RESHAPE_R, _RESHAPE_M, _RESHAPE_N
    K = P * Q * R

    rng = numpy.random.default_rng(1)
    frames = [rng.integers(0, 255, size=(M, N), dtype="uint8") for _ in range(K)]
    data_uris = []
    for i, frame in enumerate(frames):
        filepath = Path(tmpdir) / f"frame{i:05}.tif"
        tifffile.imwrite(str(filepath), frame)
        data_uris.append(ensure_uri(str(filepath)))

    full = numpy.stack(frames).reshape(P, Q, R, M, N)
    idx_cube = numpy.broadcast_to(
        numpy.arange(K).reshape(P, Q, R, 1, 1), (P, Q, R, M, N)
    )
    struct = ArrayStructure(
        shape=(P, Q, R, M, N),
        chunks=((1,) * P, (1,) * Q, (1,) * R, (M,), (N,)),
        data_type=BuiltinDtype.from_numpy_dtype(numpy.dtype("uint8")),
    )
    pre_reshape_chunks = [[1] * K, [M], [N]]
    slice_input = (slice(0, 2), 1, slice(0, 4, 2))

    adapter = in_memory(readable_storage=[tmpdir])
    await adapter.startup()
    try:
        await adapter.create_node(
            key="seq",
            structure_family="array",
            metadata={},
            data_sources=[
                DataSource(
                    structure_family="array",
                    mimetype="multipart/related;type=image/tiff",
                    structure=asdict(struct),
                    parameters={},
                    properties={"chunks": pre_reshape_chunks},
                    management="external",
                    assets=[
                        # `num` starts at `num_offset` (e.g. 1-based), but the
                        # assets are still in dense stacking order.
                        Asset(
                            parameter="data_uris",
                            num=i + num_offset,
                            data_uri=data_uri,
                            is_directory=False,
                        )
                        for i, data_uri in enumerate(data_uris)
                    ],
                )
            ],
        )
        x = await adapter.lookup_adapter(["seq"])

        reference = full[slice_input]
        # Expected 0-based stacking ranks (offset already accounted for).
        expected_indices = set(numpy.unique(idx_cube[slice_input]).tolist())

        lazy = await x._get_lazy_adapter(slice=slice_input)
        assert lazy is not None
        resolved_indices = {
            i for i, uri in enumerate(lazy.filepaths._data_uris) if uri is not None
        }
        assert resolved_indices == expected_indices

        result = await x.read(slice=slice_input)
        numpy.testing.assert_array_equal(result, reference)
    finally:
        await adapter.shutdown()


async def _register_ahead_hdf5(adapter, tmpdir, *, file_frames=3, ahead_frames=5):
    """Register an external HDF5 array whose catalog structure is ahead of the file.

    The backing file holds `file_frames` frames of shape `(rows, cols)`, but the
    catalog structure advertises `ahead_frames`, mimicking a streaming append
    where the catalog shape ran ahead of this reader's view of the file. Returns
    the backing file path.
    """
    rows, cols = 2, 4
    filepath = Path(tmpdir) / "streaming.h5"
    with h5py.File(filepath, "w", libver="latest") as f:
        f.create_dataset(
            "data",
            data=numpy.ones((file_frames, rows, cols)),
            maxshape=(None, rows, cols),
        )
    ahead_structure = ArrayStructure(
        shape=(ahead_frames, rows, cols),
        chunks=((ahead_frames,), (rows,), (cols,)),
        data_type=BuiltinDtype.from_numpy_dtype(numpy.dtype("float64")),
    )
    await adapter.create_node(
        key="streaming",
        structure_family=StructureFamily.array,
        metadata={},
        data_sources=[
            DataSource(
                structure_family="array",
                mimetype="application/x-hdf5",
                structure=asdict(ahead_structure),
                parameters={"dataset": "data"},
                management="external",
                assets=[
                    Asset(
                        parameter="data_uris",
                        num=0,
                        data_uri=ensure_uri(str(filepath)),
                        is_directory=False,
                    )
                ],
            )
        ],
    )
    return filepath


@pytest.mark.asyncio
async def test_structure_ahead_of_recently_modified_file_is_transient(tmpdir):
    # The catalog structure is ahead of the data on disk and the backing file
    # was just written, so a streaming append is plausibly in progress. The
    # read raises the transient `DataNotReadyError`.
    adapter = in_memory(readable_storage=[tmpdir])
    await adapter.startup()
    try:
        await _register_ahead_hdf5(adapter, tmpdir)
        x = await adapter.lookup_adapter(["streaming"])
        with pytest.raises(DataNotReadyError):
            await x.read()
    finally:
        await adapter.shutdown()


@pytest.mark.asyncio
async def test_structure_ahead_of_stale_file_is_permanent(tmpdir):
    # The catalog structure is ahead of the data on disk but the backing file
    # has not been touched for a long time, so the data is at rest and will not
    # catch up. The read is downgraded to a permanent `IncompatibleShapeError`.
    adapter = in_memory(readable_storage=[tmpdir])
    await adapter.startup()
    try:
        filepath = await _register_ahead_hdf5(adapter, tmpdir)
        stale = time.time() - 3600
        os.utime(filepath, (stale, stale))
        x = await adapter.lookup_adapter(["streaming"])
        with pytest.raises(IncompatibleShapeError):
            await x.read()
    finally:
        await adapter.shutdown()


@pytest.mark.asyncio
async def test_write_table_external_direct(a, tmpdir):
    df = pandas.DataFrame(numpy.ones((5, 3)), columns=list("abc"))
    filepath = str(tmpdir / "file.csv")
    data_uri = ensure_uri(filepath)
    df.to_csv(filepath, index=False)
    dfa = CSVAdapter.from_uris(data_uri)
    structure = asdict(dfa.structure())
    await a.create_node(
        key="x",
        structure_family=StructureFamily.table,
        metadata={},
        data_sources=[
            DataSource(
                structure_family="table",
                mimetype="text/csv",
                structure=structure,
                parameters={},
                management="external",
                assets=[
                    Asset(
                        parameter="data_uris",
                        num=0,
                        data_uri=data_uri,
                        is_directory=False,
                    )
                ],
            )
        ],
    )
    x = await a.lookup_adapter(["x"])
    pandas.testing.assert_frame_equal(await x.read(), df)


@pytest.mark.asyncio
async def test_write_array_internal_direct(a, tmpdir):
    from tiled.media_type_registration import default_deserialization_registry

    arr = numpy.ones((5, 3))
    ad = ArrayAdapter.from_array(arr)
    structure = ad.structure()
    await a.create_node(
        key="x",
        structure_family="array",
        metadata={},
        data_sources=[
            DataSource(
                structure_family="array",
                structure=structure,
                management="writable",
            )
        ],
    )
    x = await a.lookup_adapter(["x"])

    media_type = "application/octet-stream"
    body = arr.tobytes()
    deserializer = default_deserialization_registry.dispatch("array", media_type)
    await x.write(media_type, deserializer, x, body)

    val = await x.read()
    assert numpy.array_equal(val, arr)


def test_write_array_internal_via_client(client):
    expected = numpy.array([1, 3, 7])
    x = client.write_array(expected)
    actual = x.read()
    assert numpy.array_equal(actual, expected)

    y = client.write_array(dask.array.from_array(expected, chunks=((1, 1, 1),)))
    actual = y.read()
    assert numpy.array_equal(actual, expected)


def test_write_table_internal_via_client(client):
    expected = pandas.DataFrame(numpy.ones((5, 3)), columns=list("abc"))
    x = client.write_table(expected)
    actual = x.read()
    pandas.testing.assert_frame_equal(actual, expected)

    # y = client.write_array(dask.array.from_array(expected, chunks=((1, 1, 1),)))
    # actual = y.read()
    # assert numpy.array_equal(actual, expected)
    # pandas.testing.assert_frame_equal(actual, expected)


def test_write_xarray_dataset(client):
    ds = xarray.Dataset(
        {"temp": (["time"], numpy.array([101, 102, 103]))},
        coords={"time": (["time"], numpy.array([1, 2, 3]))},
    )
    dsc = write_xarray_dataset(client, ds, key="test_xarray_dataset")
    assert set(dsc) == {"temp", "time"}
    # smoke test
    dsc["temp"][:]
    dsc["time"][:]
    dsc.read()


@pytest.mark.asyncio
async def test_delete_catalog_tree(tmpdir):
    # Do not use client fixture here.
    # The Context must be opened inside the test or we run into
    # event loop crossing issues with the Postgres test.
    tree = in_memory(writable_storage=str(tmpdir))
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)

        a = client.create_container("a")
        b = a.create_container("b")
        b.write_array([1, 2, 3])
        b.write_array([4, 5, 6])
        c = b.create_container("c")
        d = c.create_container("d")
        d.write_array([7, 8, 9])

        nodes_before_delete = (await tree.context.execute("SELECT * from nodes")).all()
        assert len(nodes_before_delete) == 7 + 1  # +1 for the root node
        data_sources_before_delete = (
            await tree.context.execute("SELECT * from data_sources")
        ).all()
        assert len(data_sources_before_delete) == 3
        assets_before_delete = (
            await tree.context.execute("SELECT * from assets")
        ).all()
        assert len(assets_before_delete) == 3

        with pytest.raises(Conflicts, match="Cannot delete a node that is not empty."):
            await tree.delete()

        with pytest.raises(WouldDeleteData):
            await tree.delete(recursive=True)  # external_only=True by default
        with pytest.raises(WouldDeleteData):
            await tree.delete(recursive=True, external_only=True)
        await tree.delete(recursive=True, external_only=False)

        nodes_after_delete = (await tree.context.execute("SELECT * from nodes")).all()
        assert len(nodes_after_delete) == 0 + 1  # the root node that should remain
        data_sources_after_delete = (
            await tree.context.execute("SELECT * from data_sources")
        ).all()
        assert len(data_sources_after_delete) == 0
        assets_after_delete = (await tree.context.execute("SELECT * from assets")).all()
        assert len(assets_after_delete) == 0


@pytest.mark.asyncio
async def test_delete_contents(tmpdir):
    # Do not use client fixture here.
    # The Context must be opened inside the test or we run into
    # event loop crossing issues with the Postgres test.
    tree = in_memory(writable_storage=str(tmpdir))
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)

        # a has children b1 and b2, which each contain arrays
        a = client.create_container("a")
        b1 = a.create_container("b1")
        b1.write_array([1, 2, 3], key="test_1")
        b1.write_array([4, 5, 6], key="test_2")
        b1.write_array([7, 8, 9], key="test_3")
        b2 = a.create_container("b2")
        b2.write_array([10, 11, 12], key="test_4")
        b2.write_array([13, 14, 15], key="test_5")
        a.create_container("b3")  # empty container

        assert set(client) == {"a"}
        assert set(client["a"]) == {"b1", "b2", "b3"}
        assert set(client["a"]["b1"]) == {"test_1", "test_2", "test_3"}
        assert set(client["a"]["b2"]) == {"test_4", "test_5"}

        # Check the database state before deletion
        nodes_before_delete = (await tree.context.execute("SELECT * from nodes")).all()
        assert len(nodes_before_delete) == 9 + 1
        data_sources_before_delete = (
            await tree.context.execute("SELECT * from data_sources")
        ).all()
        assert len(data_sources_before_delete) == 5
        assets_before_delete = (
            await tree.context.execute("SELECT * from assets")
        ).all()
        assert len(assets_before_delete) == 5

        # Trying to delete a non-empty node without recursive=True should raise
        with pytest.raises(
            ClientError, match="Cannot delete a node that is not empty."
        ):
            client["a"].delete_contents(["b1"], recursive=False, external_only=True)

        # Trying to delete internal data with external_only=True should raise
        with pytest.raises(
            ClientError, match="Some items in this tree are internally managed."
        ):
            client["a"].delete_contents(["b1"], recursive=True, external_only=True)

        # Delete arrays from b1 (as a scalar and as a list), and then b1 itself
        b1.delete_contents("test_1", external_only=False)
        assert set(client["a"]["b1"].keys()) == {"test_2", "test_3"}
        b1.delete_contents(["test_2", "test_3"], external_only=False)
        assert set(client["a"]["b1"].keys()) == set()
        client["a"].delete_contents(["b1"], recursive=False, external_only=True)
        assert set(client["a"]) == {"b2", "b3"}

        # Delete all contents of a, including the non-empty b2 and the empty b3
        client["a"].delete_contents(external_only=False, recursive=True)
        assert set(client["a"]) == set()

        # Check the database state; only a and the root node should remain.
        nodes_after_delete = (await tree.context.execute("SELECT * from nodes")).all()
        assert len(nodes_after_delete) == 1 + 1
        data_sources_after_delete = (
            await tree.context.execute("SELECT * from data_sources")
        ).all()
        assert len(data_sources_after_delete) == 0
        assets_after_delete = (await tree.context.execute("SELECT * from assets")).all()
        assert len(assets_after_delete) == 0


@pytest.mark.asyncio
async def test_delete_with_external_nodes(tmpdir):
    # Do not use client fixture here.
    # The Context must be opened inside the test or we run into
    # event loop crossing issues with the Postgres test.
    (tmpdir / "readable").mkdir()
    (tmpdir / "writable").mkdir()
    tree = in_memory(
        readable_storage=[str(tmpdir / "readable")],
        writable_storage={"filesystem": str(tmpdir / "writable")},
    )

    # Create some external data to register
    for i in range(1, 5):
        with open(tmpdir / "readable" / f"test_{i}.csv", "w") as file:
            file.write(
                """a, b, c
                    1, 2, 3
                    4, 5, 6
                """
            )
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)

        # a has children b1 and b2, which each contain arrays
        a = client.create_container("a")
        b1 = a.create_container("b1")
        await register(b1, tmpdir / "readable" / "test_1.csv")
        await register(b1, tmpdir / "readable" / "test_2.csv")
        b2 = a.create_container("b2")
        await register(b2, tmpdir / "readable" / "test_3.csv")
        await register(b2, tmpdir / "readable" / "test_4.csv")

        assert list(client) == ["a"]
        assert list(client["a"]) == ["b1", "b2"]
        assert list(client["a"]["b1"]) == ["test_1", "test_2"]
        assert list(client["a"]["b2"]) == ["test_3", "test_4"]

        nodes_before_delete = (await tree.context.execute("SELECT * from nodes")).all()
        assert len(nodes_before_delete) == 7 + 1  # +1 for the root node
        data_sources_before_delete = (
            await tree.context.execute("SELECT * from data_sources")
        ).all()
        assert len(data_sources_before_delete) == 4
        assets_before_delete = (
            await tree.context.execute("SELECT * from assets")
        ).all()
        assert len(assets_before_delete) == 4

        # Delete all children of b1, and b1 itself.
        client["a"].delete_contents("b1", recursive=True)

        assert list(client) == ["a"]
        assert list(client["a"]) == ["b2"]
        assert list(client["a"]["b2"]) == ["test_3", "test_4"]  # not affected
        nodes_after_delete = (await tree.context.execute("SELECT * from nodes")).all()
        assert len(nodes_after_delete) == 4 + 1  # +1 for the root node
        data_sources_after_delete = (
            await tree.context.execute("SELECT * from data_sources")
        ).all()
        assert len(data_sources_after_delete) == 2
        assets_after_delete = (await tree.context.execute("SELECT * from assets")).all()
        assert len(assets_after_delete) == 2


@pytest.mark.asyncio
async def test_delete_sql_assets(sql_storage_uri):
    # Do not use client fixture here.
    # The Context must be opened inside the test or we run into
    # event loop crossing issues with the Postgres test.

    tree = in_memory(writable_storage={"sql": sql_storage_uri})
    storage = cast(SQLStorage, get_storage(parse_storage(sql_storage_uri).uri))

    # Create some tables to write
    table_1 = pyarrow.Table.from_pydict({"a": [1, 2, 3], "b": [4.0, 5.0, 6.0]})
    table_2 = pyarrow.Table.from_pydict({"c": [4, 5, 6], "d": ["7", "8", "9"]})

    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)

        # a has children b1 and b2, which each contain arrays
        a = client.create_container("a")
        b1 = a.create_container("b1")
        t1 = b1.create_appendable_table(schema=table_1.schema, key="table_1")
        t1.append_partition(0, table_1)
        t1.append_partition(0, table_1)
        t2 = b1.create_appendable_table(schema=table_2.schema, key="table_2")
        t2.append_partition(0, table_2)
        assert t1.read() is not None
        assert t2.read() is not None

        # Check the SQL storage directly
        t1_table_name = t1.data_sources()[0].parameters["table_name"]
        t1_dataset_id = t1.data_sources()[0].parameters["dataset_id"]
        t2_table_name = t2.data_sources()[0].parameters["table_name"]
        t2_dataset_id = t2.data_sources()[0].parameters["dataset_id"]
        with closing(storage.connect()) as conn:
            assert sql_table_exists(conn, storage.dialect, t1_table_name)
            assert sql_table_exists(conn, storage.dialect, t2_table_name)
            with conn.cursor() as cursor:
                cursor.execute(
                    f'SELECT COUNT(*) FROM "{t1_table_name}" '
                    f"WHERE _dataset_id = {t1_dataset_id:d};",
                )
                assert cursor.fetchone()[0] == 6
                cursor.execute(
                    f'SELECT COUNT(*) FROM "{t2_table_name}" '
                    f"WHERE _dataset_id = {t2_dataset_id:d};",
                )
                assert cursor.fetchone()[0] == 3

        # Add another table to b2 -- a copy of table_1 with the same schema
        b2 = a.create_container("b2")
        t1c = b2.create_appendable_table(schema=table_1.schema, key="table_1_copy")
        t1c.append_partition(0, table_1)
        assert t1c.read() is not None

        # Check the catalog state before deletion
        assert list(client) == ["a"]
        assert list(client["a"]) == ["b1", "b2"]
        assert list(client["a"]["b1"]) == ["table_1", "table_2"]
        assert list(client["a"]["b2"]) == ["table_1_copy"]

        # Check the number of nodes, data sources, and assets
        nodes_before_delete = (await tree.context.execute("SELECT * from nodes")).all()
        assert len(nodes_before_delete) == 6 + 1  # +1 for the root node
        data_sources_before_delete = (
            await tree.context.execute("SELECT * from data_sources")
        ).all()
        assert len(data_sources_before_delete) == 3
        assets_before_delete = (
            await tree.context.execute("SELECT * from assets")
        ).all()
        assert len(assets_before_delete) == 1  # single sql asset

        # Check the SQL storage directly
        t1c_table_name = t1c.data_sources()[0].parameters["table_name"]
        t1c_dataset_id = t1c.data_sources()[0].parameters["dataset_id"]
        assert t1c_table_name == t1_table_name
        assert t1c_dataset_id != t1_dataset_id
        with closing(storage.connect()) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    f'SELECT COUNT(*) FROM "{t1_table_name}";',
                )
                assert cursor.fetchone()[0] == 9
                cursor.execute(
                    f'SELECT COUNT(*) FROM "{t2_table_name}";',
                )
                assert cursor.fetchone()[0] == 3
                cursor.execute(
                    f'SELECT COUNT(*) FROM "{t1c_table_name}" '
                    f"WHERE _dataset_id = {t1c_dataset_id:d};",
                )
                assert cursor.fetchone()[0] == 3

        # Delete all children of b1 (tables t1 and t2), but not b1 itself.
        client["a"]["b1"].delete_contents(
            client["a"]["b1"].keys(), recursive=True, external_only=False
        )
        with closing(storage.connect()) as conn:
            with conn.cursor() as cursor:
                assert sql_table_exists(conn, storage.dialect, t1_table_name)
                cursor.execute(
                    f'SELECT COUNT(*) FROM "{t1_table_name}";',
                )
                assert cursor.fetchone()[0] == 3  # 6 rows deleted
                # Entire t2 deleted
                assert not sql_table_exists(conn, storage.dialect, t2_table_name)

        assert list(client) == ["a"]
        assert list(client["a"]) == ["b1", "b2"]
        assert (
            list(client["a"]["b1"]) == []
        )  # children deleted (2 nodes, 2 data sources, 0 assets)
        assert list(client["a"]["b2"]) == ["table_1_copy"]  # not affected
        nodes_after_delete = (await tree.context.execute("SELECT * from nodes")).all()
        assert len(nodes_after_delete) == 4 + 1  # +1 for the root node
        data_sources_after_delete = (
            await tree.context.execute("SELECT * from data_sources")
        ).all()
        assert len(data_sources_after_delete) == 1
        assets_after_delete = (await tree.context.execute("SELECT * from assets")).all()
        assert len(assets_after_delete) == 1

        # Close and dispose the SQL storage
    storage.dispose()


@pytest.mark.asyncio
async def test_delete_internal_sql_asset(sql_storage_uri):
    """
    The Asset of a SQL-backed table is the storage database, shared by all
    such tables. delete_asset refuses it; the rows of every dataset remain, and
    deleting the node is what removes them.
    """
    tree = in_memory(writable_storage={"sql": sql_storage_uri})
    storage = cast(SQLStorage, get_storage(parse_storage(sql_storage_uri).uri))
    table = pyarrow.Table.from_pydict({"a": [1, 2, 3], "b": [4.0, 5.0, 6.0]})

    def rows_per_dataset(table_name):
        with closing(storage.connect()) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    f'SELECT _dataset_id, COUNT(*) FROM "{table_name}" '
                    "GROUP BY _dataset_id ORDER BY _dataset_id"
                )
                return [(int(d), int(n)) for d, n in cursor.fetchall()]

    with Context.from_app(build_app(tree)) as context:
        client = from_context(context, include_data_sources=True)
        # Two nodes in the same table (same schema), both with data.
        keep = client.create_appendable_table(schema=table.schema, key="keep")
        keep.append_partition(0, table)
        gone = client.create_appendable_table(schema=table.schema, key="gone")
        gone.append_partition(0, table)
        gone.append_partition(0, table)
        table_name = keep.data_sources()[0].parameters["table_name"]
        dataset_ids = {
            key: client[key].data_sources()[0].parameters["dataset_id"]
            for key in ("keep", "gone")
        }
        assert rows_per_dataset(table_name) == [
            (dataset_ids["keep"], 3),
            (dataset_ids["gone"], 6),
        ]
        asset_id = gone.data_sources()[0].assets[0].id

        node = await tree.lookup_adapter(["gone"])
        for external_only in (True, False):
            with pytest.raises(Conflicts):
                await node.delete_asset(asset_id, external_only=external_only)
        # Over HTTP: 409, and nothing changed.
        response = context.http_client.delete(
            "/api/v1/asset/gone", params={"id": asset_id, "external_only": "false"}
        )
        assert response.status_code == HTTP_409_CONFLICT
        assert rows_per_dataset(table_name) == [
            (dataset_ids["keep"], 3),
            (dataset_ids["gone"], 6),
        ]
        assets_after = (await tree.context.execute("SELECT * from assets")).all()
        assert len(assets_after) == 1

        # Deleting the node removes exactly its rows; the table stays for 'keep'.
        client.delete_contents("gone", external_only=False)
        assert rows_per_dataset(table_name) == [(dataset_ids["keep"], 3)]
        # Deleting the last node drops the table.
        client.delete_contents("keep", external_only=False)
        with closing(storage.connect()) as conn:
            assert not sql_table_exists(conn, storage.dialect, table_name)
    storage.dispose()


# ---------------------------------------------------------------------------
# Hypothesis: pagination completeness
# ---------------------------------------------------------------------------
# The adapter is started once per module (per dialect) and reused across all
# hypothesis examples. Each example creates a fresh child container, runs its
# traversal inside it, then deletes it, keeping the shared DB clean.
#
# asyncio: hypothesis does not support async test functions, so we keep a
# single event loop alive for the lifetime of the fixture and drive all
# coroutines with loop.run_until_complete().
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def sqlite_adapter_for_hypothesis(tmp_path_factory):
    loop = asyncio.new_event_loop()
    tmpdir = tmp_path_factory.mktemp("hyp_sqlite")
    adapter = in_memory(writable_storage=str(tmpdir))
    loop.run_until_complete(adapter.startup())
    yield adapter, loop
    loop.run_until_complete(adapter.shutdown())
    loop.close()


def test_failed_init_does_not_leak_password():
    # Init fails (nothing listens on port 1); the error must not echo the URI.
    import traceback

    from tiled.catalog import from_uri

    password = "leaky-secret"
    uri = f"postgresql+asyncpg://user:{password}@127.0.0.1:1/db"

    with pytest.raises(Exception) as excinfo:
        from_uri(uri, init_if_not_exists=True)

    assert password not in "".join(traceback.format_exception(excinfo.value))


@pytest.fixture(scope="module")
def postgresql_adapter_for_hypothesis(tmp_path_factory):
    from tiled.catalog import from_uri

    from .conftest import TILED_TEST_POSTGRESQL_URI, temp_postgres

    if not TILED_TEST_POSTGRESQL_URI:
        pytest.skip("No TILED_TEST_POSTGRESQL_URI configured")
    loop = asyncio.new_event_loop()
    tmpdir = tmp_path_factory.mktemp("hyp_pg")

    async def _setup():
        ctx = temp_postgres(TILED_TEST_POSTGRESQL_URI)
        uri = await ctx.__aenter__()
        adapter = from_uri(uri, writable_storage=str(tmpdir), init_if_not_exists=True)
        await adapter.startup()
        return adapter, ctx

    adapter, ctx = loop.run_until_complete(_setup())
    yield adapter, loop

    async def _teardown():
        await adapter.shutdown()
        await ctx.__aexit__(None, None, None)

    loop.run_until_complete(_teardown())
    loop.close()


@pytest.fixture(
    scope="module",
    params=["sqlite_adapter_for_hypothesis", "postgresql_adapter_for_hypothesis"],
)
def catalog_adapter_for_hypothesis(request):
    yield request.getfixturevalue(request.param)


@given(
    n_items=st.integers(min_value=0, max_value=50),
    page_size=st.integers(min_value=1, max_value=20),
    direction=st.sampled_from([1, -1]),
)
@settings(deadline=None, max_examples=50)
def test_cursor_pagination_completeness(
    catalog_adapter_for_hypothesis, n_items, page_size, direction
):
    """Traversing all cursor pages yields every item exactly once, in order.

    Properties checked:
    - total count matches n_items
    - no duplicates across pages
    - order matches insertion order (ASC) or reverse insertion order (DESC),
      since id is strictly monotonic
    """
    adapter, loop = catalog_adapter_for_hypothesis

    async def run():
        # Use a unique container key so parallel/sequential examples don't collide.
        import uuid

        container_key = uuid.uuid4().hex
        await adapter.create_node(
            key=container_key,
            metadata={},
            structure_family=StructureFamily.container,
            specs=[],
        )
        child = await adapter.lookup_adapter([container_key])
        try:
            keys_inserted = [str(i) for i in range(n_items)]
            for key in keys_inserted:
                await child.create_node(
                    key=key,
                    metadata={},
                    structure_family=StructureFamily.container,
                    specs=[],
                )
            sorted_child = child.sort([("", direction)])
            collected = []
            cursor = None
            while True:
                page, next_cursor = await sorted_child.keys_page(
                    cursor=cursor, limit=page_size
                )
                collected.extend(page)
                if next_cursor is None:
                    break
                cursor = next_cursor
            return keys_inserted, collected
        finally:
            child_adapter = await adapter.lookup_adapter([container_key])
            await child_adapter.delete(recursive=True, external_only=False)

    keys_inserted, collected = loop.run_until_complete(run())

    assert len(collected) == n_items, "total item count must match"
    assert len(set(collected)) == len(collected), "no duplicates across pages"
    if direction == 1:
        assert collected == keys_inserted, "ASC traversal must match insertion order"
    else:
        assert collected == list(reversed(keys_inserted)), (
            "DESC traversal must match reverse insertion order"
        )


@pytest.mark.asyncio
async def test_delete_external_asset_registered_twice(tmpdir):
    # Do not use client fixture here.
    # The Context must be opened inside the test or we run into
    # event loop crossing issues with the Postgres test.
    tree = in_memory(readable_storage=[str(tmpdir)])
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)

        for i in range(1, 4):
            with open(tmpdir / f"test_{i}.csv", "w") as file:
                file.write(
                    """a, b, c
                        1, 2, 3
                        4, 5, 6
                    """
                )
        # a has children b1 and b2, which each contain arrays
        a = client.create_container("a")
        b1 = a.create_container("b1")
        await register(b1, tmpdir / "test_1.csv")
        await register(b1, tmpdir / "test_2.csv")
        b2 = a.create_container("b2")
        await register(b2, tmpdir / "test_1.csv")
        await register(b2, tmpdir / "test_3.csv")

        # test_1.csv is registered in both b1 and b2
        assert client["a"]["b1"]["test_1"].read() is not None
        assert client["a"]["b2"]["test_1"].read() is not None

        data_sources_before_delete = (
            await tree.context.execute("SELECT * from data_sources")
        ).all()
        assert len(data_sources_before_delete) == 4
        assets_after_delete = (await tree.context.execute("SELECT * from assets")).all()
        assert len(assets_after_delete) == 3  # shared by two data sources

        a.delete_contents("b2", recursive=True)

        data_sources_after_delete = (
            await tree.context.execute("SELECT * from data_sources")
        ).all()
        assert len(data_sources_after_delete) == 2
        assets_after_delete = (await tree.context.execute("SELECT * from assets")).all()
        assert len(assets_after_delete) == 2

        # The asset in b1 should still be accessible.
        client["a"]["b1"]["test_1"].read()

        a.delete_contents("b1", recursive=True)
        data_sources_after_second_delete = (
            await tree.context.execute("SELECT * from data_sources")
        ).all()
        assert len(data_sources_after_second_delete) == 0
        assets_after_second_delete = (
            await tree.context.execute("SELECT * from assets")
        ).all()
        assert len(assets_after_second_delete) == 0


@pytest.mark.asyncio
async def test_delete_shared_external_asset(tmpdir):
    """Deleting a shared external asset from one node dissociates it there but
    retains the Asset record (and file) while other nodes still reference it."""
    tree = in_memory(readable_storage=[str(tmpdir)])
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)

        with open(tmpdir / "shared.csv", "w") as file:
            file.write("a,b,c\n1,2,3\n4,5,6\n")

        a = client.create_container("a")
        b1 = a.create_container("b1")
        b2 = a.create_container("b2")
        await register(b1, tmpdir / "shared.csv")
        await register(b2, tmpdir / "shared.csv")

        assets_before = (await tree.context.execute("SELECT * from assets")).all()
        assert len(assets_before) == 1  # single shared asset

        # Find the asset id as seen from b1's leaf node.
        b1_node = await tree.lookup_adapter(["a", "b1", "shared"])
        (b1_ds,) = await b1_node.data_sources(include_assets=True)
        asset_id = b1_ds.assets[0].id

        # External assets are not internally managed, so external_only=True is
        # permitted. Because the asset is still referenced by b2, only the
        # association is removed.
        result = await b1_node.delete_asset(asset_id, external_only=True)
        assert result == {"asset_deleted": False, "data_deleted": False}

        # The Asset record and the file remain; b2 can still read it.
        assets_after_first = (await tree.context.execute("SELECT * from assets")).all()
        assert len(assets_after_first) == 1
        assert (tmpdir / "shared.csv").exists()
        client["a"]["b2"]["shared"].read()
        # b1 no longer has the asset.
        assert await b1_node.asset_by_id(asset_id) is None

        # Deleting from the last referencing node removes the Asset record, but
        # (being external) leaves the file on disk.
        b2_node = await tree.lookup_adapter(["a", "b2", "shared"])
        result = await b2_node.delete_asset(asset_id, external_only=True)
        assert result == {"asset_deleted": True, "data_deleted": False}
        assets_after_second = (await tree.context.execute("SELECT * from assets")).all()
        assert len(assets_after_second) == 0
        assert (tmpdir / "shared.csv").exists()


@pytest.mark.parametrize(
    "assets",
    [
        [
            Asset(
                data_uri="file://localhost/test1",
                is_directory=False,
                parameter="filepath",
                num=None,
            ),
            Asset(
                data_uri="file://localhost/test2",
                is_directory=False,
                parameter="filepath",
                num=1,
            ),
        ],
        [
            Asset(
                data_uri="file://localhost/test1",
                is_directory=False,
                parameter="filepath",
                num=1,
            ),
            Asset(
                data_uri="file://localhost/test2",
                is_directory=False,
                parameter="filepath",
                num=None,
            ),
        ],
        [
            Asset(
                data_uri="file://localhost/test1",
                is_directory=False,
                parameter="filepath",
                num=None,
            ),
            Asset(
                data_uri="file://localhost/test2",
                is_directory=False,
                parameter="filepath",
                num=None,
            ),
        ],
        [
            Asset(
                data_uri="file://localhost/test1",
                is_directory=False,
                parameter="filepath",
                num=1,
            ),
            Asset(
                data_uri="file://localhost/test2",
                is_directory=False,
                parameter="filepath",
                num=1,
            ),
        ],
    ],
    ids=[
        "null-then-int",
        "int-then-null",
        "duplicate-null",
        "duplicate-int",
    ],
)
@pytest.mark.asyncio
async def test_constraints_on_parameter_and_num(a, assets, tmpdir):
    "Test constraints enforced by database on 'parameter' and 'num'."
    arr_adapter = ArrayAdapter.from_array([1, 2, 3])
    # The files need not exist, but they must be where the catalog may read.
    assets = [
        asset.model_copy(
            update={"data_uri": ensure_uri(tmpdir / Path(asset.data_uri).name)}
        )
        for asset in assets
    ]
    with pytest.raises(
        (
            sqlalchemy.exc.IntegrityError,  # SQLite
            sqlalchemy.exc.DBAPIError,  # PostgreSQL
        )
    ):
        await a.create_node(
            key="test",
            structure_family=arr_adapter.structure_family,
            metadata=dict(arr_adapter.metadata()),
            specs=arr_adapter.specs,
            data_sources=[
                DataSource(
                    structure_family=arr_adapter.structure_family,
                    mimetype="text/csv",
                    structure=arr_adapter.structure(),
                    parameters={},
                    management=Management.external,
                    assets=assets,
                )
            ],
        )


@pytest.mark.asyncio
async def test_init_db_logging(sqlite_or_postgres_uri, tmpdir, caplog):
    config = {
        "database": {
            "uri": "sqlite://",  # in-memory
        },
        "trees": [
            {
                "tree": "catalog",
                "path": "/",
                "args": {
                    "uri": sqlite_or_postgres_uri,
                    "writable_storage": str(tmpdir / "data"),
                    "init_if_not_exists": True,
                },
            },
        ],
    }
    # Issue 721 notes that the logging of the subprocess that creates
    # a database logs normal things to error. This test looks at the log
    # and fails if an error log happens. This could catch anything that is
    # an error during the app build.
    import logging

    with caplog.at_level(logging.INFO):
        app = build_app_from_config(config)
        for record in caplog.records:
            assert record.levelname != "ERROR", f"Error found creating app {record.msg}"
        assert app


@pytest.mark.parametrize(
    "exact_count_limit, expected_lower_bound", [(None, 10), (5, 6), (-1, 10)]
)
@pytest.mark.asyncio
async def test_container_length(
    sqlite_or_postgres_uri, exact_count_limit, expected_lower_bound
):
    config = {
        "trees": [
            {
                "tree": "catalog",
                "path": "/",
                "args": {
                    "uri": sqlite_or_postgres_uri,
                    "init_if_not_exists": True,
                },
            },
        ],
    }
    if exact_count_limit is not None:
        config["exact_count_limit"] = exact_count_limit

    app = build_app_from_config(config)

    # Turn off autovacuum in Postgres (just in case)
    # Create a separate engine to avoid interfeing with the running loop
    if sqlite_or_postgres_uri.startswith("postgresql"):
        engine = create_async_engine(
            ensure_specified_sql_driver(sqlite_or_postgres_uri)
        )
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    """
                    ALTER TABLE nodes
                    SET (autovacuum_enabled = false,
                        autovacuum_analyze_threshold = 0);
                """
                )
            )

    with Context.from_app(app) as context:
        client = from_context(context)

        # Create a container with some nested nodes
        a = client.create_container("a")
        for i in range(10):
            b = a.create_container(key=f"node_{i}")
            b.create_container(key=f"subnode_{i}")

        # Before analyzing the table, the length should be thresholded
        len_from_metadata = client["a"].item["attributes"]["structure"]["count"]
        assert len_from_metadata == expected_lower_bound

        # Analyze the table to get update pg_statistics
        if sqlite_or_postgres_uri.startswith("postgresql"):
            async with engine.connect() as conn:
                conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
                await conn.execute(text("VACUUM ANALYZE nodes;"))
            await engine.dispose()

        # After analyzing, the length should be updated (at least be approximate)
        len_from_metadata = client["a"].item["attributes"]["structure"]["count"]
        assert len_from_metadata <= 10

        # len() returns the exact count
        assert len(client["a"]) == 10


@pytest.mark.parametrize(
    "desired, expected",
    [((None, None, None, None), (5, 5, 10, 10)), ((7, 11, 13, 17), (7, 11, 13, 17))],
)
def test_pooling_config(sqlite_or_postgres_uri, sql_storage_uri, desired, expected):
    config = {
        "trees": [
            {
                "tree": "catalog",
                "path": "/",
                "args": {
                    "uri": sqlite_or_postgres_uri,
                    "writable_storage": sql_storage_uri,
                    "init_if_not_exists": True,
                },
            },
        ]
    }
    pool_config = {
        "catalog_pool_size": desired[0],
        "storage_pool_size": desired[1],
        "catalog_max_overflow": desired[2],
        "storage_max_overflow": desired[3],
    }
    if any(v is not None for v in desired):
        config.update(pool_config)

    app = build_app_from_config(config)

    # Check the catalog pool
    catalog_pool = app.state.root_tree.context.engine.pool
    assert isinstance(catalog_pool, AsyncAdaptedQueuePool)
    assert catalog_pool.size() == expected[0]
    assert catalog_pool._max_overflow == expected[2]

    # Check the storage pool
    storage = get_storage(ensure_uri(sanitize_uri(sql_storage_uri)[0]))
    storage: SQLStorage = cast(SQLStorage, storage)

    if sql_storage_uri.startswith("duckdb"):
        # DuckDB does not support pooling
        assert isinstance(storage._connection_pool, StaticPool)
        assert storage.pool_size == 1
        assert storage.max_overflow == 0
    else:
        assert isinstance(storage._connection_pool, QueuePool)
        assert storage.pool_size == expected[1]
        assert storage.max_overflow == expected[3]
        assert storage._connection_pool.size() == expected[1]
        assert storage._connection_pool._max_overflow == expected[3]

    storage.dispose()


# ---- ACL predicate SQL shape (tag ids as a single array parameter) ----


def test_access_predicate_uses_array_parameter_on_postgresql():
    query = AccessTagsFilter(["a"])
    query.tag_ids = [30, 10, 20, 10]
    condition = _access_tags_predicate(query, catalog_orm.Node, 7, "postgresql")
    sql = str(
        condition.compile(
            dialect=postgresql_dialect.dialect(),
            compile_kwargs={"literal_binds": True},
        )
    )
    assert "= ANY (ARRAY[10, 20, 30])" in sql  # deduplicated, sorted, one array
    assert "IN (" not in sql
    parameterized = str(condition.compile(dialect=postgresql_dialect.dialect()))
    assert parameterized.count("%(") == 2  # parent id + the one array parameter


def test_access_predicate_uses_in_list_on_sqlite():
    query = AccessTagsFilter(["a"])
    query.tag_ids = [2, 1]
    condition = _access_tags_predicate(query, catalog_orm.Node, 7, "sqlite")
    sql = str(
        condition.compile(
            dialect=sqlite_dialect.dialect(), compile_kwargs={"literal_binds": True}
        )
    )
    assert "IN (1, 2)" in sql


# ---- Resolved access-tag-id cache ----
# Companion to the granted-tags cache tests in test_access_policy.py.


class FakeTimer:
    "A clock that only moves when told to."

    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def record_access_tags_statements(adapter):
    "Record (statement, parameters) of every query on access_tags from here on."
    statements = []

    def record(conn, cursor, statement, parameters, context, executemany):
        if "access_tags" in statement:
            statements.append((statement, parameters))

    event.listen(adapter.context.engine.sync_engine, "before_cursor_execute", record)
    return statements


async def insert_access_tags(adapter, names):
    async with adapter.context.session() as db:
        await db.execute(
            insert(catalog_orm.AccessTag.__table__),
            [{"name": name, "is_public": False} for name in names],
        )
        await db.commit()


@pytest.mark.asyncio
async def test_resolved_tag_ids_cached_per_catalog_context(tmpdir):
    "Two catalogs with different id spaces must not share resolved ids."
    # Distinct named in-memory databases: with the plain ':memory:' URI both
    # adapters would share one pooled engine (and thus one database).
    adapter_a = in_memory(
        named_memory="acl_cache_a", writable_storage=str(tmpdir / "a")
    )
    adapter_b = in_memory(
        named_memory="acl_cache_b", writable_storage=str(tmpdir / "b")
    )
    try:
        for adapter, names in [
            (adapter_a, ["tag_one", "tag_two"]),
            (adapter_b, ["tag_two", "tag_one"]),  # reversed insert order: ids differ
        ]:
            await adapter.startup()
            async with adapter.context.session() as db:
                for name in names:
                    await db.execute(
                        insert(catalog_orm.AccessTag.__table__).values(
                            name=name, is_public=False
                        )
                    )
                await db.commit()
        ids_a = await adapter_a.resolve_access_tag_ids(["tag_one"])
        ids_b = await adapter_b.resolve_access_tag_ids(["tag_one"])
        assert ids_a != ids_b  # different id spaces, correctly isolated
        # Second resolution is a cache hit: the same (immutable) tuple.
        assert await adapter_a.resolve_access_tag_ids(["tag_one"]) is ids_a
        assert isinstance(ids_a, tuple)
    finally:
        await adapter_a.shutdown()
        await adapter_b.shutdown()


@pytest.mark.asyncio
async def test_resolved_tag_ids_cache_hit_issues_no_query(a):
    await insert_access_tags(a, ["tag_one", "tag_two"])
    statements = record_access_tags_statements(a)
    ids = await a.resolve_access_tag_ids(["tag_one", "tag_two"])
    assert len(ids) == 2
    assert ids == tuple(sorted(ids))
    assert len(statements) == 1
    # The same names in another order (and repeated) are the same entry.
    assert await a.resolve_access_tag_ids(["tag_two", "tag_one", "tag_two"]) is ids
    assert len(statements) == 1
    # Other names are not.
    assert await a.resolve_access_tag_ids(["tag_one"]) != ids
    assert len(statements) == 2
    assert await a.resolve_access_tag_ids([]) == ()
    assert len(statements) == 2


@pytest.mark.asyncio
async def test_resolved_tag_ids_cache_expires(a):
    timer = FakeTimer()
    a.context.access_tag_ids_cache = CompiledTagsCache(64, 60, timer=timer)
    await insert_access_tags(a, ["tag_one"])
    statements = record_access_tags_statements(a)
    ids = await a.resolve_access_tag_ids(["tag_one"])
    timer.now += 59
    assert await a.resolve_access_tag_ids(["tag_one"]) is ids
    assert len(statements) == 1  # still fresh
    timer.now += 2  # past the 60 s window; a hit does NOT extend it
    assert await a.resolve_access_tag_ids(["tag_one"]) == ids
    assert len(statements) == 2


@pytest.mark.asyncio
async def test_resolved_tag_ids_cache_invalidated_by_version_change(a):
    await insert_access_tags(a, ["tag_one"])
    statements = record_access_tags_statements(a)
    ids = await a.resolve_access_tag_ids(["tag_one"])
    mark_compiled_tags_changed()
    assert await a.resolve_access_tag_ids(["tag_one"]) == ids
    assert len(statements) == 2


@pytest.mark.asyncio
async def test_resolved_tag_ids_cache_disabled_with_zero_ttl(a):
    a.context.access_tag_ids_cache = CompiledTagsCache(64, 0)
    await insert_access_tags(a, ["tag_one"])
    statements = record_access_tags_statements(a)
    ids = await a.resolve_access_tag_ids(["tag_one"])
    assert len(ids) == 1
    assert await a.resolve_access_tag_ids(["tag_one"]) == ids
    assert len(statements) == 2
    assert len(a.context.access_tag_ids_cache) == 0


@pytest.mark.parametrize("ttl", [-1, float("nan")])
def test_access_tag_ids_cache_ttl_out_of_range(monkeypatch, ttl):
    "A catalog is not made with a TTL that the cache refuses."
    monkeypatch.setattr("tiled.catalog.adapter.ACCESS_TAG_IDS_CACHE_TTL", ttl)
    with pytest.raises(ValueError, match="cache TTL must be a non-negative number"):
        in_memory()


@pytest.mark.parametrize(
    ("value", "accepted"), [("0", True), ("2.5", True), ("soon", False)]
)
def test_access_tag_ids_cache_ttl_environment_variable(value, accepted):
    "The TTL is read when the module is imported, so check it in a new process."
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "from tiled.catalog import adapter; print(adapter.ACCESS_TAG_IDS_CACHE_TTL)",
        ],
        env={**os.environ, "TILED_ACCESS_TAG_IDS_CACHE_TTL": value},
        capture_output=True,
        text=True,
    )
    if accepted:
        assert result.returncode == 0, result.stderr
        assert float(result.stdout) == float(value)
    else:
        assert result.returncode != 0
        assert "ValueError" in result.stderr


@pytest.mark.asyncio
async def test_resolved_tag_ids_not_cached_when_tags_change_during_lookup(
    a, monkeypatch
):
    "Ids read just before a recompile finished must not be served after it."
    await insert_access_tags(a, ["tag_one"])
    lookups = []

    async def lookup_during_recompile(connection, names):
        result = await access_tag_ids_by_name(connection, names)
        lookups.append(names)
        if len(lookups) == 1:
            mark_compiled_tags_changed()
        return result

    monkeypatch.setattr(
        "tiled.catalog.adapter.access_tag_ids_by_name", lookup_during_recompile
    )
    ids = await a.resolve_access_tag_ids(["tag_one"])
    assert await a.resolve_access_tag_ids(["tag_one"]) == ids
    assert len(lookups) == 2  # the first result was not cached
    assert await a.resolve_access_tag_ids(["tag_one"]) == ids
    assert len(lookups) == 2  # the second was


async def register_by_catalog_write(adapter, names):
    async with adapter.context.session() as db:
        await _resolve_access_tags(db, names)
        await db.commit()


async def register_by_graph_write(adapter, names):
    async with adapter.context.engine.begin() as conn:
        await _resolve_access_tag_ids_for_write(conn, names)


@pytest.mark.parametrize(
    "register_tags", [register_by_catalog_write, register_by_graph_write]
)
@pytest.mark.asyncio
async def test_resolved_tag_ids_include_newly_registered_tag_at_once(a, register_tags):
    """
    A tag row registered by a write is used by the very next resolution.

    A principal's tag has no row until the principal's first write (or the
    next compiler run). Reads before that resolve the tag to nothing. If
    that result were served from the cache after the write, the principal
    could not see what they just wrote.
    """
    names = ["public", "user:dave"]
    before = await a.resolve_access_tag_ids(names)
    assert len(before) == 1  # only 'public' has a row

    statements = record_access_tags_statements(a)
    assert await a.resolve_access_tag_ids(names) is before
    # The name that has an id was served from the cache; only the name
    # without a row was looked up again.
    ((_, parameters),) = statements
    assert "user:dave" in repr(parameters)
    assert "public" not in repr(parameters)

    version = compiled_tags_version()
    await register_tags(a, ["user:dave"])
    after = await a.resolve_access_tag_ids(names)
    assert len(after) == 2
    assert set(before) < set(after)
    # This needs no invalidation, so it works across server processes too.
    assert compiled_tags_version() == version

    # Every name has a row now: later calls are plain cache hits.
    statements.clear()
    assert await a.resolve_access_tag_ids(names) is after
    assert statements == []


@pytest.mark.asyncio
async def test_resolved_tag_ids_ignore_rolled_back_registration(a):
    names = ["public", "user:erin"]
    before = await a.resolve_access_tag_ids(names)
    async with a.context.session() as db:
        await _resolve_access_tags(db, ["user:erin"])
        await db.rollback()
    assert await a.resolve_access_tag_ids(names) is before
    # The name is still looked for, and found once a write commits.
    await register_by_catalog_write(a, ["user:erin"])
    assert len(await a.resolve_access_tag_ids(names)) == 2


class OwnTagOnlyPolicy:
    "Grants a principal only the nodes that carry the principal's own tag."

    def __init__(self, tag):
        self.tag = tag

    async def allowed_scopes(self, node, principal, authn_access_tags, authn_scopes):
        return {"read:metadata"}

    async def filters(self, node, principal, authn_access_tags, authn_scopes, scopes):
        return [AccessTagsFilter([self.tag])]


@pytest.mark.asyncio
async def test_first_write_visible_through_another_servers_cache(tmpdir):
    """
    A principal's first node is visible at once from every server process.

    Two adapters on one database stand for two server processes, each with
    its own cache. The principal reads through one (which caches that their
    tag resolves to nothing), writes through the other (which registers the
    tag), and then reads through the first again.
    """
    reader = in_memory(named_memory="acl_two_servers", writable_storage=str(tmpdir))
    writer = in_memory(named_memory="acl_two_servers", writable_storage=str(tmpdir))
    assert reader.context is not writer.context
    assert (
        reader.context.access_tag_ids_cache is not writer.context.access_tag_ids_cache
    )
    policy = OwnTagOnlyPolicy("user:frank")
    metrics = collections.defaultdict(lambda: collections.defaultdict(float))

    async def visible_to_frank(adapter, key):
        filtered = await filter_for_access(
            adapter, policy, None, None, set(), ["read:metadata"], metrics
        )
        return key in await filtered.keys_range(0, None)

    try:
        await reader.startup()
        await writer.startup()
        assert not await visible_to_frank(reader, "first_node")

        await writer.create_node(
            StructureFamily.container, {}, key="first_node", access_tags=["user:frank"]
        )

        assert await visible_to_frank(writer, "first_node")
        assert await visible_to_frank(reader, "first_node")
    finally:
        await reader.shutdown()
        await writer.shutdown()


@pytest.mark.asyncio
async def test_assets_are_registered_in_bulk(a, tmpdir):
    """
    The assets of a data source are found, created and associated together, so
    the number of statements does not grow with the number of assets.
    """
    arr_adapter = ArrayAdapter.from_array([1, 2, 3])

    def assets(nums, size=None):
        # The files need not exist, but they must be where the catalog may read.
        return [
            Asset(
                data_uri=ensure_uri(tmpdir / f"image{num}.tiff"),
                is_directory=False,
                parameter="data_uris",
                num=num,
                size=size,
            )
            for num in nums
        ]

    def data_source(assets, id=None):
        return DataSource(
            id=id,
            structure_family=arr_adapter.structure_family,
            mimetype="multipart/related;type=image/tiff",
            structure=arr_adapter.structure(),
            parameters={},
            management=Management.external,
            assets=assets,
        )

    statements = []

    def record(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement)

    count = 1200  # more than one batch
    event.listen(a.context.engine.sync_engine, "before_cursor_execute", record)
    try:
        node = await a.create_node(
            key="test",
            structure_family=arr_adapter.structure_family,
            metadata={},
            data_sources=[data_source(assets(range(count)))],
        )
        assert len(statements) < 30
        (created,) = await node.data_sources(include_assets=True)
        assert [asset.num for asset in created.assets] == list(range(count))
        assert {asset.size for asset in created.assets} == {None}

        # Register the same assets again, now with a size, and as many new ones.
        # An asset given twice is associated once, as it is first given.
        statements.clear()
        repeated = assets([0], size=7)[0].model_copy(update={"num": 2 * count})
        updated = data_source(
            assets(range(2 * count), size=7) + [repeated], id=created.id
        )
        await node.put_data_source(updated, patch=None)
        assert len(statements) < 30
    finally:
        event.remove(a.context.engine.sync_engine, "before_cursor_execute", record)
    (stored,) = await node.data_sources(include_assets=True)
    assert [asset.num for asset in stored.assets] == list(range(2 * count))
    assert {asset.size for asset in stored.assets} == {7}
    assert [asset.id for asset in stored.assets[:count]] == [
        asset.id for asset in created.assets
    ]
