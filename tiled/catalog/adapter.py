import collections
import copy
import dataclasses
import importlib
import itertools as it
import json
import logging
import operator
import os
import shutil
import time
import uuid
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime
from functools import partial, reduce
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Literal,
    cast,
)
from urllib.parse import urlparse

import anyio
from fastapi import HTTPException
from sqlalchemy import (
    Integer,
    Text,
    and_,
    any_,
    bindparam,
    delete,
    exists,
    false,
    func,
    insert,
    literal,
    not_,
    or_,
    select,
    text,
    true,
    type_coerce,
    update,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, REGCONFIG, TEXT
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased, selectinload
from sqlalchemy.sql.expression import cast as sql_cast
from sqlalchemy.sql.sqltypes import MatchType
from starlette.status import (
    HTTP_403_FORBIDDEN,
    HTTP_404_NOT_FOUND,
    HTTP_405_METHOD_NOT_ALLOWED,
    HTTP_415_UNSUPPORTED_MEDIA_TYPE,
)

from tiled.queries import (
    AccessTagsFilter,
    Comparison,
    Contains,
    Eq,
    FullText,
    In,
    KeyLike,
    KeyPresent,
    KeysFilter,
    Like,
    NotEq,
    NotIn,
    Operator,
    SpecsQuery,
    StructureFamilyQuery,
)

from ..access_control.protocols import normalize_access_tags
from ..adapters.utils import DataNotReadyError, IncompatibleShapeError
from ..mimetypes import (
    APACHE_ARROW_FILE_MIME_TYPE,
    AWKWARD_BUFFERS_MIMETYPE,
    DEFAULT_ADAPTERS_BY_MIMETYPE,
    PARQUET_MIMETYPE,
    RAGGED_SQL_MIMETYPE,
    SPARSE_BLOCKS_PARQUET_MIMETYPE,
    TILED_SQL_TABLE_MIMETYPE,
    ZARR_MIMETYPE,
)
from ..query_registration import QueryTranslationRegistry
from ..server.connection_pool import (
    close_database_connection_pool,
    get_database_engine,
    is_memory_sqlite,
)
from ..server.core import NoEntry
from ..server.schemas import (
    Asset,
    ContainerChildCreatedEvent,
    ContainerChildMetadataUpdatedEvent,
    DataSource,
    Management,
    Revision,
    StreamClosedEvent,
)
from ..server.settings import DatabaseSettings
from ..server.streaming import StreamingCache
from ..server.webhooks import WebhookDispatcher
from ..storage import (
    SQL_STORAGE_SCHEMES,
    SUPPORTED_OBJECT_URI_SCHEMES,
    FileStorage,
    ObjectStorage,
    SQLStorage,
    acquire_storage,
    get_storage,
    mtime_from_uri,
    parse_storage,
    register_storage,
    release_storage,
    storage_registry_key,
)
from ..structures.core import Spec, StructureFamily
from ..utils import (
    UNCHANGED,
    Conflicts,
    OneShotCachedMap,
    UnsafePath,
    UnsupportedQueryType,
    ensure_awaitable,
    ensure_specified_sql_driver,
    import_object,
    is_safe_key,
    path_from_uri,
)
from . import orm
from .core import (
    check_catalog_database,
    initialize_catalog_database,
    initialize_database,
    register_tag_rows,
    resolve_access_tag_ids,
)
from .explain import ExplainAsyncSession
from .utils import compute_structure_id

if TYPE_CHECKING:
    from ..adapters.protocols import AnyAdapter
    from ..ndslice import NDBlock

logger = logging.getLogger(__name__)


def is_unique_violation(exc: IntegrityError) -> bool:
    """Tell whether an IntegrityError is a violated UNIQUE constraint.

    SQLAlchemy gives every IntegrityError the same code, so the driver's
    error is looked at: the SQLSTATE on PostgreSQL, the message on SQLite.
    """
    orig = exc.orig
    if getattr(orig, "sqlstate", None) == "23505":  # PostgreSQL unique_violation
        return True
    return "UNIQUE constraint failed" in str(orig)  # SQLite


# Checking whether a file is a symbolic link costs one `lstat` call. On a
# network filesystem that is a round trip to the server (a millisecond or
# more), whereas listing a directory returns the type of every entry in it
# for a few microseconds each. So for a data source with many files, it is
# much cheaper to list their directory once than to check them one by one.

# Minimum number of files in the same directory before we list that directory
# instead of checking each file individually. Below this, the individual
# checks are cheap enough and a listing is not worth it.
LISTING_MIN_FILES = 64

# Upper bound on how much of a directory we are willing to read, as a multiple
# of the number of files we are looking for. A directory may hold far more
# files than the ones in this data source (millions, in the worst case), so we
# stop listing after reading this many entries per requested file. Any files
# not found by then are checked individually.
LISTING_ENTRIES_PER_FILE = 50

# Files that could not be judged from a listing (too few in their directory,
# listing stopped early, file missing, etc.) are checked individually. If
# there are at least LSTAT_MIN_FILES of them in total, across all directories,
# the checks run in parallel in LSTAT_THREADS threads; otherwise sequentially.
LSTAT_MIN_FILES = 64
LSTAT_THREADS = 16


def _links_in_listing(directory, names):
    """Find the names in the listing of the directory.

    Returns the names that are symbolic links and the names that were found.
    A name that was not found is not known to be absent: the listing may have
    been abandoned, the type of the entry may not have been told, or the filesystem
    may match names more loosely than Python compares them (ignoring case, for example).
    """
    links, found = set(), set()
    limit = LISTING_ENTRIES_PER_FILE * len(names)
    try:
        with os.scandir(directory) as entries:
            for count, entry in enumerate(entries, start=1):
                if entry.name in names:
                    try:
                        # Where the listing does not give the type of the
                        # entries, this looks at the file, and may fail.
                        is_link = entry.is_symlink()
                    except OSError:
                        pass
                    else:
                        found.add(entry.name)
                        if is_link:
                            links.add(entry.name)
                        if len(found) == len(names):
                            break
                if count >= limit:
                    break
    except OSError:
        pass  # Not a directory that can be listed.
    return links, found


def _is_link(path):
    "Tell whether the path is a symbolic link; None if that cannot be told."
    try:
        return path.is_symlink()
    except (OSError, RuntimeError, ValueError):
        return None


def file_uris_outside_directories(data_uris, directories):
    """Return the `file://` URIs that do not lead into one of the directories.

    Paths are compared after resolving `..` and symbolic links, in the URIs
    and in the directories alike. This reads the filesystem.
    """
    resolved_directories = []
    for directory in directories:
        try:
            resolved_directories.append(Path(directory).resolve())
        except (OSError, RuntimeError):
            continue

    def is_outside(resolved):
        return not any(
            resolved.is_relative_to(directory) for directory in resolved_directories
        )

    outside = set()  # positions in data_uris
    # The files of one data source tend to share a directory. It is resolved
    # once, and each file is then looked at only for a link.
    files_by_parent = {}
    for position, data_uri in enumerate(data_uris):
        if urlparse(data_uri).scheme != "file":
            continue  # not a path
        try:
            path = path_from_uri(data_uri)
            if path.name in ("", ".", ".."):
                if is_outside(path.resolve()):
                    outside.add(position)
            else:
                files_by_parent.setdefault(path.parent, []).append(
                    (position, path.name)
                )
        except (OSError, RuntimeError, ValueError):
            # For example a loop of symbolic links, or a null byte.
            outside.add(position)
    resolved_parents = {}
    links = set()  # (parent, name)
    unseen = []  # (parent, name) of the files that no listing showed
    for parent, files in files_by_parent.items():
        try:
            resolved_parents[parent] = parent.resolve()
        except (OSError, RuntimeError, ValueError):
            outside.update(position for position, _ in files)
            continue
        names = {name for _, name in files}
        found = set()
        if len(names) >= LISTING_MIN_FILES:
            listed_links, found = _links_in_listing(resolved_parents[parent], names)
            links.update((parent, name) for name in listed_links)
        unseen.extend((parent, name) for name in names - found)
    # These are looked at one by one.
    paths = [resolved_parents[parent] / name for parent, name in unseen]
    if len(paths) >= LSTAT_MIN_FILES:
        with ThreadPoolExecutor(LSTAT_THREADS) as pool:
            answers = list(pool.map(_is_link, paths))
    else:
        answers = [_is_link(path) for path in paths]
    unknown = {file for file, answer in zip(unseen, answers) if answer is None}
    links.update(file for file, answer in zip(unseen, answers) if answer)
    for parent, resolved_parent in resolved_parents.items():
        for position, name in files_by_parent[parent]:
            if (parent, name) in unknown:
                outside.add(position)
                continue
            resolved = resolved_parent / name
            if (parent, name) in links:
                try:
                    resolved = resolved.resolve()
                except (OSError, RuntimeError, ValueError):
                    outside.add(position)
                    continue
            if is_outside(resolved):
                outside.add(position)
    return [
        data_uri for position, data_uri in enumerate(data_uris) if position in outside
    ]


# When a read fails because the catalog structure shape is ahead of the data
# actually present in storage, treat it as a transient "not ready"
# condition (rather than a permanent error) only if the backing file was
# modified within this many seconds. This distinguishes an in-progress
# streaming append from a write that was aborted and left at rest.
ARRAY_NOT_READY_WINDOW = float(os.getenv("TILED_ARRAY_NOT_READY_WINDOW", "10.0"))

# work_mem granted (per transaction, PostgreSQL only) to the asset
# garbage-collection query in delete_tree. Its hash joins cover the deleted
# subtree's closure and asset associations, which spill to disk at the server
# default (typically 4 MB) when deleting large subtrees.
DELETE_ASSETS_WORK_MEM = os.getenv("TILED_DELETE_ASSETS_WORK_MEM", "256MB")

# If a data source has many assets, they are registered this many at a time,
# to keep the number of bound parameters of a statement within what the database accepts.
ASSETS_BATCH_SIZE = 500

# When data is uploaded, how is it saved?
# TODO: Make this configurable at Catalog construction time.
DEFAULT_CREATION_MIMETYPE = {
    StructureFamily.array: ZARR_MIMETYPE,
    StructureFamily.awkward: AWKWARD_BUFFERS_MIMETYPE,
    StructureFamily.ragged: RAGGED_SQL_MIMETYPE,
    StructureFamily.sparse: SPARSE_BLOCKS_PARQUET_MIMETYPE,
    StructureFamily.table: PARQUET_MIMETYPE,
}

# TODO: make type[Adapter] after #1047
STORAGE_ADAPTERS_BY_MIMETYPE = OneShotCachedMap[str, type](
    {
        ZARR_MIMETYPE: lambda: (
            importlib.import_module("...adapters.zarr", __name__).ZarrArrayAdapter
        ),
        AWKWARD_BUFFERS_MIMETYPE: lambda: (
            importlib.import_module(
                "...adapters.awkward", __name__
            ).AwkwardBuffersAdapter
        ),
        PARQUET_MIMETYPE: lambda: (
            importlib.import_module(
                "...adapters.parquet", __name__
            ).ParquetDatasetAdapter
        ),
        "text/csv": lambda: (
            importlib.import_module("...adapters.csv", __name__).CSVAdapter
        ),
        SPARSE_BLOCKS_PARQUET_MIMETYPE: lambda: (
            importlib.import_module(
                "...adapters.sparse_blocks_parquet", __name__
            ).SparseBlocksParquetAdapter
        ),
        APACHE_ARROW_FILE_MIME_TYPE: lambda: (
            importlib.import_module("...adapters.arrow", __name__).ArrowAdapter
        ),
        TILED_SQL_TABLE_MIMETYPE: lambda: (
            importlib.import_module("...adapters.sql", __name__).SQLAdapter
        ),
        RAGGED_SQL_MIMETYPE: lambda: (
            importlib.import_module("...adapters.ragged", __name__).RaggedSQLAdapter
        ),
    }
)


class RootNode:
    """
    Node representing the root of the tree.

    This node is special because the state configuring this node arises from
    server initialization (typically a configuration file) not from the
    database.

    It mocks the relevant part of the interface of .orm.Node.
    """

    structure_family = StructureFamily.container

    def __init__(self, metadata, specs, top_level_access_tags):
        self.id = 0
        self.parent = None
        self.metadata_ = metadata or {}
        self.specs = specs or []
        self.key = ""
        self.data_sources = None

        self.access_tags = normalize_access_tags(top_level_access_tags or [])


async def _resolve_access_tags(db, access_tag_names):
    """
    Resolve access tag names to orm.AccessTag rows in the given session.

    Fetches only the requested names (an indexed IN lookup, not a scan of
    the access_tags table). A node cannot be associated with a tag that has
    no row, so unknown names raise. Normally the access policy has already
    validated the tags; this fires only for requests that bypassed the
    policy or raced a tag-definition resync, and it uses the same status
    code that the policy check produces (403).

    Principal tags are slightly different: these need to exist at write,
    possibly before the access tags compiler has been able to create them.
    """
    await register_tag_rows(await db.connection(), access_tag_names)
    tag_rows = (
        (
            await db.execute(
                select(orm.AccessTag).where(orm.AccessTag.name.in_(access_tag_names))
            )
        )
        .scalars()
        .all()
    )
    missing = set(access_tag_names) - {tag.name for tag in tag_rows}
    if missing:
        raise HTTPException(
            status_code=HTTP_403_FORBIDDEN,
            detail=f"Cannot apply access tags that are not defined: {sorted(missing)}",
        )
    return list(tag_rows)


class Context:
    def __init__(
        self,
        database_settings: DatabaseSettings,
        writable_storage=None,
        readable_storage=None,
        adapters_by_mimetype=None,
        cache_config=None,
        key_maker=lambda: str(uuid.uuid4()),
        storage_pool_size=5,
        storage_max_overflow=10,
        webhook_secret_keys: list[str] | None = None,
    ):
        self.engine = get_database_engine(database_settings)
        self.database_settings = database_settings
        self.writable_storage = {}
        self.readable_storage = {}

        # Back-compat: `writable_storage` used to be a dict: we want its values.
        if isinstance(writable_storage, dict):
            writable_storage = list(writable_storage.values())
        # Back-compat: `writable_storage` used to be a filepath.
        if isinstance(writable_storage, (str, Path)):
            writable_storage = [writable_storage]
        if isinstance(readable_storage, str):
            raise ValueError(
                "readable_storage should be a list of URIs, paths, or dicts"
            )

        for item in writable_storage or []:
            storage = parse_storage(
                item, pool_size=storage_pool_size, max_overflow=storage_max_overflow
            )
            self.writable_storage[storage.uri] = storage
        for item in readable_storage or []:
            storage = parse_storage(item)
            self.readable_storage[storage.uri] = storage
        # Writable storage should also be readable.
        self.readable_storage.update(self.writable_storage)
        # Register all storage in a registry that enables Adapters to access
        # credentials (if applicable). This makes storage usable even if this
        # Context is never started; startup() additionally takes references,
        # which shutdown() releases to close connections.
        for item in self.readable_storage.values():
            register_storage(item)
        self._acquired_storage = []

        self.key_maker = key_maker
        adapters_by_mimetype = adapters_by_mimetype or {}
        # If adapters_by_mimetype comes from a configuration file,
        # objects are given as importable strings, like "package.module:Reader".
        for key, value in list(adapters_by_mimetype.items()):
            if isinstance(value, str):
                adapters_by_mimetype[key] = import_object(value)
        # User-provided adapters take precedence over defaults.
        merged_adapters_by_mimetype = collections.ChainMap(
            adapters_by_mimetype, DEFAULT_ADAPTERS_BY_MIMETYPE
        )
        self.adapters_by_mimetype = merged_adapters_by_mimetype
        self.cache_config = cache_config
        self.webhook_secret_keys: list[str] = webhook_secret_keys or []
        self.webhook_dispatcher = None

    def session(self):
        "Convenience method for constructing an AsyncSession context"
        return ExplainAsyncSession(self.engine, autoflush=False, expire_on_commit=False)

    async def execute(self, statement, explain=None):
        "Debugging convenience utility, not exposed to server"
        async with self.session() as db:
            result = await db.execute(text(statement), explain=explain)
            await db.commit()
            return result

    async def startup(self):
        if is_memory_sqlite(self.engine.url):
            # Special-case for in-memory SQLite: Because it is transient we can
            # skip over anything related to migrations.
            await initialize_database(self.engine)
        else:
            await check_catalog_database(self.engine)

        self.streaming_cache = None
        if self.cache_config:
            uri = self.cache_config.get("uri")
            if self.cache_config.get("sentinels") or (uri and uri.startswith("redis")):
                self.cache_config["datastore"] = "redis"
            elif uri and uri.startswith("memory"):
                self.cache_config["datastore"] = "memory"
            self.streaming_cache = StreamingCache(self.cache_config)

        self.webhook_dispatcher = None
        if self.webhook_secret_keys:
            self.webhook_dispatcher = WebhookDispatcher(
                self.session,
                secret_keys=self.webhook_secret_keys,
            )
            await self.webhook_dispatcher.startup()

        self._acquire_storage()

    def _acquire_storage(self):
        "Take a reference to each storage; see release_storage."
        if self._acquired_storage:
            return  # already started
        # Keyed by id(): not all Storage types are hashable.
        canonical = {}
        try:
            for storage in self.readable_storage.values():
                canonical[id(storage)] = acquire_storage(storage)
                self._acquired_storage.append(canonical[id(storage)])
        except Exception:
            self._release_storage()
            raise
        # If a previous shutdown released (and closed) this storage, an equal
        # instance may since have been created; use that one, so that this
        # Context shares its pool.
        for mapping in (self.writable_storage, self.readable_storage):
            for uri, storage in mapping.items():
                mapping[uri] = canonical[id(storage)]

    def _release_storage(self):
        while self._acquired_storage:
            release_storage(self._acquired_storage.pop())

    async def shutdown(self):
        if self.webhook_dispatcher is not None:
            await self.webhook_dispatcher.shutdown()
        await close_database_connection_pool(self.database_settings)
        # Close storage connections once no started Context uses them.
        self._release_storage()


class CatalogNodeAdapter:
    query_registry = QueryTranslationRegistry()
    register_query = query_registry.register
    register_query_lazy = query_registry.register_lazy

    def __init__(
        self,
        context,
        node,
        *,
        conditions=None,
        queries=None,
        sorting: list[tuple[str, Literal[1, -1]]] | None = None,
        mount_path: list[str] | None = None,
        create_mount_nodes_if_not_exist: bool = False,
        deep: bool = False,
        max_depth: int | None = None,
        access_filters=None,
    ):
        self.context = context
        self.node = node
        self.sorting = sorting or [("", 1)]
        (
            self.order_by_clauses,
            self.default_sorting_direction,
        ) = construct_order_by_clauses(self.sorting)
        self.conditions = conditions or []
        # (AccessTagsFilter, compiled clause) pairs kept separate from
        # `conditions`. In non-deep mode `apply_conditions` appends each clause;
        # in deep mode `_scope_statement` applies the query along the path.
        self.access_filters = access_filters or []
        self.queries = queries or []
        # When True, listing/counting methods below scope to ALL descendants
        # (via nodes_closure) rather than just direct children. See search_deep().
        self.deep = deep
        self.max_depth = max_depth
        self.structure_family = node.structure_family
        self.specs = [Spec(**spec) for spec in node.specs]
        self.startup_tasks = [self.startup]
        if mount_path:
            self.startup_tasks.append(
                partial(
                    self.create_mount,
                    mount_path,
                    create_if_not_exist=create_mount_nodes_if_not_exist,
                    specs=node.specs,
                    access_tags=node.access_tags,
                )
            )
        self.shutdown_tasks = [self.shutdown]

    async def path_segments(self):
        statement = (
            select(orm.Node.key)
            .where(orm.Node.id != 0)
            .join(orm.NodesClosure, orm.NodesClosure.ancestor == orm.Node.id)
            .where(orm.NodesClosure.descendant == self.node.id)
            .order_by(orm.NodesClosure.depth.desc())
        )

        async with self.context.session() as db:
            return (await db.execute(statement)).scalars().all()

    @property
    def access_tags(self):
        if isinstance(self.node, RootNode):
            # Configured at server startup, not stored in the database;
            # already an AccessTags frozenset of names.
            return self.node.access_tags
        return normalize_access_tags(tag.name for tag in self.node.access_tags)

    def metadata(self):
        return self.node.metadata_

    async def startup(self):
        await self.context.startup()

    async def create_mount(
        self,
        mount_path: list[str],
        *,
        create_if_not_exist=False,
        specs=None,
        access_tags=None,
    ):
        statement = node_from_segments(mount_path).with_only_columns(orm.Node.id)
        async with self.context.engine.connect() as conn:
            self.node.id = (await conn.execute(statement)).scalar()
        if self.node.id is None:
            path_str = "/" + "/".join(mount_path)
            if create_if_not_exist:
                logger.info(
                    "mount_node %r does not exist in the database. "
                    "Creating intermediate container nodes.",
                    path_str,
                )
                await _create_mount_node_segments(
                    self.context.engine,
                    mount_path,
                    specs=specs,
                    access_tags=access_tags,
                )
                # Re-query to get the id of the newly created node.
                async with self.context.engine.connect() as conn:
                    self.node.id = (await conn.execute(statement)).scalar()
            else:
                raise ValueError(
                    f"mount_node {path_str!r} was not found in the database. "
                    "Create the node first (e.g. via the admin API or tiled CLI) "
                    "and restart the server, or set "
                    "create_mount_nodes_if_not_exist: true in the config."
                )
        self.node.key = mount_path[-1]

    async def shutdown(self):
        await self.context.shutdown()

    @property
    def writable(self):
        return bool(self.context.writable_storage)

    @property
    def key(self):
        return self.node.key

    def __repr__(self):
        return f"<{type(self).__name__} {self.key}>"

    async def __aiter__(self):
        statement = self._scoped(select(orm.Node.key, orm.Node.id))
        async with self.context.session() as db:
            rows = (await db.execute(statement.order_by(*self.order_by_clauses))).all()
        if self.deep:
            relative_keys = await self.relative_keys_for_ids([row[1] for row in rows])
            return [relative_keys[row[1]] for row in rows]
        return [row[0] for row in rows]

    async def data_sources(self, include_assets: bool = False):
        """Return this node's data source(s) as pydantic `DataSource` objects.

        With `include_assets=False` (the default), the assets are NOT
        loaded: this uses the data source ORM objects already selectin-loaded
        by `lookup_adapter` and issues no query. `asset_associations` is
        `lazy="raise"`, so materializing all assets of a large file sequence
        is avoided on the common metadata/structure/truthiness paths.

        With `include_assets=True`, an explicit query eagerly loads each data
        source's `asset_associations` (and their `asset`). Only the paths
        that genuinely need assets -- the full `get_adapter()` build and the
        opt-in `?include_data_sources=true` metadata response -- should ask
        for them.
        """
        if not include_assets:
            return [
                DataSource.from_orm(ds, include_assets=False)
                for ds in (self.node.data_sources or [])
            ]
        statement = (
            select(orm.DataSource)
            .where(orm.DataSource.node_id == self.node.id)
            .options(
                selectinload(orm.DataSource.structure),
                selectinload(orm.DataSource.asset_associations).selectinload(
                    orm.DataSourceAssetAssociation.asset
                ),
            )
        )
        async with self.context.session() as db:
            ds_orms = (await db.execute(statement)).scalars().all()
        return [DataSource.from_orm(ds, include_assets=True) for ds in ds_orms]

    async def asset_by_id(self, asset_id):
        statement = (
            select(orm.Asset)
            .join(
                orm.DataSourceAssetAssociation,
                orm.DataSourceAssetAssociation.asset_id == orm.Asset.id,
            )
            .join(
                orm.DataSource,
                orm.DataSource.id == orm.DataSourceAssetAssociation.data_source_id,
            )
            .join(orm.Node, orm.Node.id == orm.DataSource.node_id)
            .where((orm.Node.id == self.node.id) & (orm.Asset.id == asset_id))
        )
        async with self.context.session() as db:
            asset = (await db.execute(statement)).scalar()
        if asset is None:
            return None  # no match
        # The caller serves the bytes of the asset, or lists its contents.
        await self._require_readable([asset.data_uri])
        return Asset.from_orm(asset)

    def structure(self):
        data_sources = self.node.data_sources or []
        if data_sources:
            assert len(data_sources) == 1  # more not yet implemented
            return DataSource.from_orm(data_sources[0], include_assets=False).structure
        return None

    def apply_conditions(self, statement):
        conditions = list(self.conditions)
        if not self.deep:
            conditions.extend(clause for _, clause in self.access_filters)
        # IF this is a sqlite database and we are doing a full text MATCH
        # query, we need a JOIN with the FTS5 virtual table.
        if (self.context.engine.dialect.name == "sqlite") and any(
            isinstance(condition.type, MatchType) for condition in conditions
        ):
            statement = statement.join(
                orm.metadata_fts5, orm.metadata_fts5.c.rowid == orm.Node.id
            )
        for condition in conditions:
            statement = statement.filter(condition)
        return statement

    async def resolve_access_tag_ids(self, names):
        """Resolve access-tag 'names' to their 'access_tags.id' values.

        Returns a list of integer ids for the names that exist (order is not
        significant; missing names are simply omitted). Used to build ACL
        filters that reference 'tag_id' literals instead of joining
        'access_tags' by name -- see 'access_tags_filter'.
        """
        async with self.context.session() as db:
            return await resolve_access_tag_ids(db, names)

    async def exact_len(self):
        "Get the exact number of child (or, in deep mode, descendant) nodes."
        statement = self._scope_statement(select(func.count()).select_from(orm.Node))
        statement = self.apply_conditions(statement)

        async with self.context.session() as db:
            return (await db.execute(statement)).scalar_one()

    async def approx_len(self) -> int | None:
        """Get an approximate number of child nodes using table statistics.

        This only works for PostgreSQL databases and does not take into account
        any filtering conditions. To be able to use these queries, the `nodes`
        must be vacuumed and analyzed regularly (at least once).

        If the database is not PostgreSQL, or if the statistics can not be
        obtained, return None.
        """
        if self.deep:
            # pg_stats counts direct children by `parent`, which cannot
            # approximate a descendant count. Fall back to exact_len.
            return None

        if self.context.engine.dialect.name == "postgresql":
            async with self.context.session() as db:
                parent_and_freqs = await db.execute(
                    text(
                        """
                SELECT unnest(most_common_vals::text::int[])::int AS parent,
                       unnest(most_common_freqs) AS freq
                FROM pg_stats
                WHERE schemaname = 'public' AND tablename = 'nodes' AND attname = 'parent';
                                """
                    )
                )
                for parent, freq in parent_and_freqs:
                    if parent == self.node.id:
                        total = (
                            await db.execute(
                                text(
                                    """
                            SELECT reltuples::bigint FROM pg_class
                            WHERE  oid = 'public.nodes'::regclass;
                                            """
                                )
                            )
                        ).scalar_one()
                        return int(total * freq)
                else:
                    return None  # Statistics can not be obtained

        elif self.context.engine.dialect.name == "sqlite":
            # SQLite has no statistics tables, so we fall back to exact count.
            return None

    async def lbound_len(self, threshold) -> int:
        """Get a fast lower bound on the number of child nodes.

        This only counts up to `threshold`+1 nodes, so is fast even for large
        containers. If result is <= `threshold`, it is exact.
        """

        limited = self._scope_statement(select(literal(1)).select_from(orm.Node)).limit(
            threshold + 1
        )
        limited = self.apply_conditions(limited).cte("limited")
        statement = select(func.count()).select_from(limited)

        async with self.context.session() as db:
            return (await db.execute(statement)).scalar_one()

    async def lookup_adapter(self, segments: list[str]):
        # TODO: Accept filter for predicate-pushdown.
        if not segments:
            return self
        if (self.conditions or self.access_filters) and len(segments) > 1:
            # There are some conditions (i.e. WHERE clauses) applied to
            # this node, either via user search queries or via access
            # control policy queries. Look up first the _direct_ child of this
            # node, if it exists within the filtered results.
            first_level = await self.lookup_adapter(segments[:1])

            # Now proceed to traverse further down the tree, if needed.
            # Search queries and access controls apply only at the top level.
            assert not first_level.conditions
            return await first_level.lookup_adapter(segments[1:])

        statement = node_from_segments(segments, root_id=self.node.id)
        statement = self.apply_conditions(statement)  # Conditions on the child node
        statement = statement.options(
            selectinload(orm.Node.data_sources).selectinload(orm.DataSource.structure)
        )

        async with self.context.session() as db:
            node = (await db.execute(statement)).scalar()
        if node is None:
            # Maybe the node does not exist, or maybe we have jumped _inside_ a file
            # whose internal contents are not indexed.

            # TODO As a performance optimization, do binary search or use some
            # tricky JSON query to find where database stops and (for example)
            # HDF5 file begins.

            for i in range(len(segments)):
                catalog_adapter = await self.lookup_adapter(segments[:i])
                if catalog_adapter.node.data_sources:
                    adapter = await catalog_adapter.get_adapter()
                    for segment in segments[i:]:
                        adapter = await anyio.to_thread.run_sync(adapter.get, segment)
                        if adapter is None:
                            raise NoEntry(segments)
                    return adapter
            raise NoEntry(segments)

        return STRUCTURES[node.structure_family](self.context, node)

    async def _require_readable(self, data_uris):
        """Respond with 403 unless every URI is in readable storage.

        External data is served only from the storage that the server is
        configured to read. A `file://` path is judged by where it leads, with
        `..` and symbolic links resolved, so that a path written to look as if
        it were inside a readable directory is not accepted. An object storage
        URI must be in a bucket of the readable object storage, and a database
        URI must name a database of the readable SQL storage. A URI with any
        other scheme, or with none, is refused: an adapter would read it as a
        path or fetch it from the network.
        """
        file_uris = []
        outside = []
        buckets = set()
        databases = set()
        for storage in self.context.readable_storage.values():
            if isinstance(storage, ObjectStorage):
                buckets.add(storage.uri)
            elif isinstance(storage, SQLStorage):
                databases.add(storage_registry_key(storage.uri))
        for data_uri in data_uris:
            scheme = urlparse(data_uri).scheme
            if scheme == "file":
                file_uris.append(data_uri)
            elif scheme in SUPPORTED_OBJECT_URI_SCHEMES:
                if ObjectStorage.parse_blob_uri(data_uri)[0] not in buckets:
                    outside.append(data_uri)
            elif scheme in SQL_STORAGE_SCHEMES:
                if storage_registry_key(data_uri) not in databases:
                    outside.append(data_uri)
            else:
                outside.append(data_uri)
        if file_uris:
            roots = [
                storage.path
                for storage in self.context.readable_storage.values()
                if isinstance(storage, FileStorage)
            ]
            # Resolving paths reads the filesystem.
            outside.extend(
                await anyio.to_thread.run_sync(
                    file_uris_outside_directories, file_uris, roots
                )
            )
        if outside:
            for data_uri in outside:
                logger.warning(
                    "Refusing %s because it is outside the readable storage "
                    "of this server.",
                    data_uri,
                )
            raise HTTPException(
                status_code=HTTP_403_FORBIDDEN,
                detail=(
                    "This server is not configured to read from the location "
                    "of this data."
                ),
            )

    def _require_managed_data(self):
        """Respond with 405 if the data of this node is externally managed.

        External data is registered to be read. This server did not write it,
        may not be the only one that reads it, and does not change it.
        """
        for data_source in self.node.data_sources or []:
            if data_source.management == Management.external:
                raise HTTPException(
                    status_code=HTTP_405_METHOD_NOT_ALLOWED,
                    detail=(
                        "The data of this node is externally managed. It cannot "
                        "be written through this server."
                    ),
                )

    def _require_location_is_external(self, data_source):
        """Respond with 403 if a client names the location of managed data.

        A client that registers data says where the data is. The server only
        reads such a location: it does not write there, and it does not remove
        what is there when the node is deleted. That holds as long as every
        data source that was given a location is externally managed.
        """
        if data_source.assets and data_source.management != Management.external:
            raise HTTPException(
                status_code=HTTP_403_FORBIDDEN,
                detail=(
                    "A data source that names the location of its data must be "
                    "externally managed."
                ),
            )

    def _require_external_is_not_in_sql_storage(self, data_source):
        """Respond with 403 for externally managed data in SQL storage.

        The server writes the tables in SQL storage, many to a database, and
        records for each one which rows are its own. If a client could register
        a table there, it would choose those rows itself. For the same reason
        an external asset cannot be a database: its URI also names a path, and
        would let a file be read from outside of readable storage.
        """
        if data_source.management != Management.external:
            return
        adapter_cls = self.context.adapters_by_mimetype.get(data_source.mimetype)
        in_sql_storage = adapter_cls is not None and any(
            issubclass(storage_cls, SQLStorage)
            for storage_cls in getattr(adapter_cls, "supported_storage", set)()
        )
        if in_sql_storage or any(
            urlparse(asset.data_uri).scheme in SQL_STORAGE_SCHEMES
            for asset in data_source.assets
        ):
            raise HTTPException(
                status_code=HTTP_403_FORBIDDEN,
                detail=(
                    "Data in SQL storage is managed by this server. It cannot "
                    "be registered or read as externally managed data."
                ),
            )

    def _delete_managed_asset(self, data_uri, **kwargs):
        """Remove data that this server stored, and nothing else.

        A file or directory is removed only from writable storage. A catalog
        may hold an internally managed data source at another location.
        """
        if urlparse(data_uri).scheme == "file":
            writable = [
                storage.path
                for storage in self.context.writable_storage.values()
                if isinstance(storage, FileStorage)
            ]
            if file_uris_outside_directories([data_uri], writable):
                logger.warning(
                    "Not removing %s because it is outside the writable storage "
                    "of this server.",
                    data_uri,
                )
                return
        delete_physical_asset(data_uri, **kwargs)

    def _adapter_parameters(self, adapter_cls, data_source):
        """The keyword arguments for building an adapter from a data source.

        The parameters of the data source come from whoever registered it. An
        adapter for a format in which a file can refer to other files is also
        told which directories this server reads, so that it follows such
        references no further. That value is set here and never by a client.
        """
        parameters = dict(data_source.parameters)
        if getattr(adapter_cls, "accepts_readable_directories", False):
            parameters["readable_directories"] = [
                storage.path
                for storage in self.context.readable_storage.values()
                if isinstance(storage, FileStorage)
            ]
        return parameters

    async def get_adapter(self):
        (data_source,) = await self.data_sources(include_assets=True)
        try:
            adapter_cls = self.context.adapters_by_mimetype[data_source.mimetype]
        except KeyError:
            raise RuntimeError(
                f"Server configuration has no adapter for mimetype {data_source.mimetype!r}"
            )
        self._require_external_is_not_in_sql_storage(data_source)
        # Every asset, also those not passed to the adapter: some adapters open
        # the first asset of the data source whatever its parameter.
        await self._require_readable(asset.data_uri for asset in data_source.assets)
        adapter = await anyio.to_thread.run_sync(
            partial(
                adapter_cls.from_catalog,
                data_source,
                self.node,
                **self._adapter_parameters(adapter_cls, data_source),
            ),
        )
        for query in self.queries:
            if hasattr(adapter, "search"):
                adapter = adapter.search(query)
        return adapter

    async def _get_lazy_adapter(
        self,
        *,
        block: "NDBlock | None" = None,
        slice: Any = ...,
    ) -> "AnyAdapter | None":
        """Build an I/O adapter that resolves only the assets a read will touch.

        Returns `None` (so the caller falls back to :meth:`get_adapter`) unless
        every precondition for lazy per-frame resolution holds:
        a single file-scheme data source whose adapter class opts in via
        `supports_lazy_assets`, whose `parameter == "data_uris"` asset `num`s
        form a contiguous run of length n (any starting offset -- 0-based,
        1-based, etc. -- so stacking rank == num - offset), and whose adapter
        can determine, from the structure and the data source `properties`,
        which files a slice touches.

        Instead of materializing all N asset rows, this reads only the data
        source's structure and properties (no assets), asks the adapter class
        which stack indices (== stacking ranks) the given `block`/`slice` needs,
        and fetches just those URIs. Keeps all DB access in the async layer; the
        adapter (built through its normal `from_catalog` entry point with a
        partially-populated URI list) resolves each URI to a filepath lazily,
        only for the indices actually read.
        """
        if self.queries:
            # Standing queries expect a fully-built adapter to search.
            return None

        # Read the data source's meta (id, mimetype, properties, structure)
        # straight from the in-memory ORM object. `Node.data_sources` and each
        # data source's `structure` are already selectin-loaded by
        # `lookup_adapter`, so this avoids an extra DB round-trip. Assets are
        # deliberately NOT touched here (asset_associations is lazy="raise").
        data_source_orms = self.node.data_sources or []
        if len(data_source_orms) != 1:
            # Zero or multiple data sources: not supported by the lazy path.
            return None
        ds = data_source_orms[0]
        if ds.structure is None:
            return None

        # The adapter class must opt in to lazy URI resolution
        try:
            adapter_cls = self.context.adapters_by_mimetype[ds.mimetype]
        except KeyError:
            return None
        if not getattr(adapter_cls, "supports_lazy_assets", False):
            return None
        # An adapter may need a property of the data source for this: without it,
        # there is no point in asking the database about the assets.
        required_property = getattr(adapter_cls, "lazy_assets_property", None)
        if required_property and not (ds.properties or {}).get(required_property):
            return None

        # Data source meta only (no assets); the structure is enough (with the
        # file count) to compute the file geometry.
        data_source = DataSource.from_orm(ds, include_assets=False)
        self._require_external_is_not_in_sql_storage(data_source)
        structure = data_source.structure

        # A block read's file selection depends ONLY on the block: read_block
        # loads the whole block along the stacking axis and applies any
        # within-block slice AFTER, to the already-loaded data. Convert the block
        # to the equivalent leading-axis slice here (pure; uses structure.chunks).
        if block is not None:
            if any(block[1:]):
                raise IndexError(block)
            slice = block.slice_from_chunks(structure.chunks)[0]

        # File count = number of numbered "data_uris" assets, NOT len(chunks[0]):
        # one file may span several native chunks along the concatenation axis.
        # The lazy path maps each 0-based stacking rank to an asset `num` via
        # rank == num - offset, valid only when the `num`s are a contiguous run
        # (offset is the smallest num: 0 for 0-based, 1 for 1-based, etc.). One
        # aggregate query yields count/min/max without materializing asset rows:
        # `count == n AND max - min == n - 1` holds iff the `num`s are exactly
        # {offset .. offset + n - 1}. On any mismatch, fall back to the full build.
        # TODO: It might be worth ensuring zero-based contiguous `num`s when writing
        # assets; then the contiguity check can be dropped.
        count_stmt = (
            select(
                func.count(orm.DataSourceAssetAssociation.num),
                func.min(orm.DataSourceAssetAssociation.num),
                func.max(orm.DataSourceAssetAssociation.num),
            )
            .where(orm.DataSourceAssetAssociation.data_source_id == ds.id)
            .where(orm.DataSourceAssetAssociation.parameter == "data_uris")
            .where(orm.DataSourceAssetAssociation.num.isnot(None))
        )

        async with self.context.session() as db:
            n, min_num, max_num = (await db.execute(count_stmt)).one()
            offset = min_num or 0  # `num`s run [offset, offset + n - 1]

            # A single backing file -- fall back to the full adapter.
            if n < 2:
                return None

            # The asset nums are not a contiguous run -- fall back to the full adapter.
            if not n or max_num - min_num != n - 1:
                return None

            # Determine which files / assets this read needs purely from geometry.
            # There is no I/O in this, but it may take long for an array of many
            # chunks: it is done in a worker thread, not on the event loop.
            indices = await anyio.to_thread.run_sync(
                partial(
                    adapter_cls.file_indices_for_slice,
                    structure,
                    n,
                    slice,
                    properties=ds.properties or {},
                    parameters=ds.parameters or {},
                )
            )
            if indices is None:
                return None

            # Fetch only the needed assets' URIs (indexed by (data_source_id, parameter, num)).
            # The read's 0-based stack indices map to `num`s by adding the offset.
            uri_stmt = (
                select(
                    orm.DataSourceAssetAssociation.num,
                    orm.Asset.data_uri,
                )
                .join(
                    orm.Asset,
                    orm.Asset.id == orm.DataSourceAssetAssociation.asset_id,
                )
                .where(orm.DataSourceAssetAssociation.data_source_id == ds.id)
                .where(orm.DataSourceAssetAssociation.parameter == "data_uris")
                .where(
                    orm.DataSourceAssetAssociation.num.in_(
                        [offset + i for i in indices]
                    )
                )
            )
            uri_rows = (await db.execute(uri_stmt)).all()

        # Build a fixed-length URI list populated with only the assets this read needs
        # (the rest left as None). Stacking rank == num - offset (contiguous run,
        # guaranteed by the precheck above), so it indexes directly into the list.
        await self._require_readable(data_uri for _, data_uri in uri_rows)
        data_uris = [None] * n
        for num, data_uri in uri_rows:
            data_uris[num - offset] = data_uri

        # One entry point for both eager and lazy: pass the partially-populated
        # URI list as the `data_uris` kwarg. `from_catalog` derives metadata/specs.
        # As above, this is done in a worker thread.
        return await anyio.to_thread.run_sync(
            partial(
                adapter_cls.from_catalog,
                data_source,
                self.node,
                **{
                    **self._adapter_parameters(adapter_cls, data_source),
                    "data_uris": data_uris,
                },
            )
        )

    def new_variation(
        self,
        *args,
        sorting=UNCHANGED,
        conditions=UNCHANGED,
        queries=UNCHANGED,
        deep=UNCHANGED,
        max_depth=UNCHANGED,
        access_filters=UNCHANGED,
        **kwargs,
    ):
        if access_filters is UNCHANGED:
            access_filters = self.access_filters
        if sorting is UNCHANGED:
            sorting = self.sorting
        if conditions is UNCHANGED:
            conditions = self.conditions
        if queries is UNCHANGED:
            queries = self.queries
        if deep is UNCHANGED:
            deep = self.deep
        if max_depth is UNCHANGED:
            max_depth = self.max_depth
        return type(self)(
            self.context,
            node=self.node,
            conditions=conditions,
            sorting=sorting,
            queries=queries,
            deep=deep,
            max_depth=max_depth,
            access_filters=access_filters,
            **kwargs,
        )

    def search(self, query):
        if self.node.data_sources:
            # Stand queries, which will be passed down to the adapter
            # when / if get_adapter() is called.
            self.queries.append(query)
            return self
        return self.query_registry(query, self)

    def search_deep(self, max_depth=None):
        """Return a variation of this node that searches ALL descendants.

        Subsequent `.search(query)` calls (and the access-policy conditions
        applied ahead of them) will match against nodes at any depth below
        this one, not just direct children. See `_scope_statement`.

        A node is in scope only if it and every container between this node
        and it satisfy the access policy, matching what path traversal
        enforces for every other route (see issue #1368).
        """
        if self.node.data_sources:
            raise NotImplementedError(
                "Deep search is not supported inside data-source-backed nodes."
            )
        return self.new_variation(deep=True, max_depth=max_depth)

    def _scope_statement(self, statement):
        """Restrict a `SELECT ... FROM nodes` statement to the nodes in scope.

        By default (self.deep is False), scope is this node's direct
        children, via the adjacency-list `parent` column.

        When self.deep is True, scope is ALL descendants of this node
        (any depth), found via the `nodes_closure` table, which is kept up
        to date by DB triggers (see orm.py). `self.max_depth`, if set, bounds
        how many levels below this node to include.
        """
        if not self.deep:
            return statement.filter(orm.Node.parent == self.node.id)
        statement = statement.join(
            orm.NodesClosure, orm.NodesClosure.descendant == orm.Node.id
        ).where(orm.NodesClosure.ancestor == self.node.id, orm.NodesClosure.depth >= 1)
        if self.max_depth is not None:
            statement = statement.where(orm.NodesClosure.depth <= self.max_depth)
        dialect_name = self.context.engine.dialect.name
        for query, _ in self.access_filters:
            statement = statement.where(
                _access_tags_predicate(query, orm.Node, orm.Node.parent, dialect_name)
            )
            # No container strictly between this node and the match may fail
            # the policy: otherwise results leak the paths of hidden containers.
            hidden = aliased(orm.Node)
            to_match = aliased(orm.NodesClosure)
            from_root = aliased(orm.NodesClosure)
            hidden_ancestor = (
                select(literal(1))
                .select_from(to_match)
                .join(from_root, from_root.descendant == to_match.ancestor)
                .join(hidden, hidden.id == to_match.ancestor)
                .where(to_match.descendant == orm.Node.id, to_match.depth >= 1)
                .where(from_root.ancestor == self.node.id, from_root.depth >= 1)
                .where(
                    not_(
                        _access_tags_predicate(
                            query, hidden, hidden.parent, dialect_name
                        )
                    )
                )
                .exists()
            )
            statement = statement.where(not_(hidden_ancestor))
        return statement

    async def relative_keys_for_ids(self, ids):
        """Map each of the given (descendant) node ids to a relative key.

        The relative key is the "/"-joined chain of key segments from just
        below this node (the deep search root) down to, and including,
        the node with the given id. Used only in deep mode: results at
        different depths may share a local `key`, so callers use this joined
        string, rather than the bare `orm.Node.key`, as an unambiguous
        identifier.
        """
        if not ids:
            return {}
        # For each id, walk its ancestor chain (via the self-row at depth=0
        # up through its ancestors), restricted to nodes at-or-below this
        # search root (i.e. excluding the root itself and anything above it).
        statement = (
            select(orm.NodesClosure.descendant, orm.Node.key, orm.NodesClosure.depth)
            .join(orm.Node, orm.Node.id == orm.NodesClosure.ancestor)
            .where(orm.NodesClosure.descendant.in_(ids))
            .where(orm.NodesClosure.ancestor != self.node.id)
            .where(
                orm.NodesClosure.ancestor.in_(
                    select(orm.NodesClosure.descendant).where(
                        orm.NodesClosure.ancestor == self.node.id
                    )
                )
            )
            .order_by(orm.NodesClosure.descendant, orm.NodesClosure.depth.desc())
        )
        async with self.context.session() as db:
            rows = (await db.execute(statement)).all()
        segments = collections.defaultdict(list)
        for descendant, key, _depth in rows:
            segments[descendant].append(key)
        return {id_: "/".join(keys) for id_, keys in segments.items()}

    def sort(self, sorting):
        return self.new_variation(sorting=sorting)

    def _scoped(self, statement):
        "Restrict a `SELECT ... FROM nodes` to the nodes in scope that match the conditions."
        return self.apply_conditions(self._scope_statement(statement))

    async def get_distinct(self, metadata, structure_families, specs, counts):
        if self.node.data_sources:
            return (await self.get_adapter()).get_disinct(
                metadata, structure_families, specs, counts
            )
        data = {}

        async with self.context.session() as db:
            if metadata:
                data["metadata"] = {}
                for key in metadata:
                    clause = orm.Node.metadata_
                    for segment in key.split("."):
                        clause = clause[segment]
                    if counts:
                        columns = (clause, func.count(clause))
                    else:
                        columns = (clause,)
                    statement = self._scoped(select(*columns)).group_by(clause)
                    results = (await db.execute(statement)).all()
                    data["metadata"][key] = format_distinct_result(results, counts)

            if structure_families:
                if counts:
                    columns = (
                        orm.Node.structure_family,
                        func.count(orm.Node.structure_family),
                    )
                else:
                    columns = (orm.Node.structure_family,)
                statement = self._scoped(select(*columns)).group_by(
                    orm.Node.structure_family
                )
                results = (await db.execute(statement)).all()

                data["structure_families"] = format_distinct_result(results, counts)

            if specs:
                if counts:
                    columns = (orm.Node.specs, func.count(orm.Node.specs))
                else:
                    columns = (orm.Node.specs,)
                statement = self._scoped(select(*columns)).group_by(orm.Node.specs)
                results = (await db.execute(statement)).all()

                data["specs"] = format_distinct_result(results, counts)

        return data

    @property
    def insert(self):
        # The only way to do "insert if does not exist" i.e. ON CONFLICT
        # is to invoke dialect-specific insert.
        if self.context.engine.dialect.name == "sqlite":
            from sqlalchemy.dialects.sqlite import insert
        elif self.context.engine.dialect.name == "postgresql":
            from sqlalchemy.dialects.postgresql import insert
        else:
            assert False  # future-proofing

        return insert

    async def create_node(
        self,
        structure_family,
        metadata,
        key=None,
        specs=None,
        data_sources=None,
        access_tags=None,
    ):
        access_tags = normalize_access_tags(access_tags or [])
        key = key or self.context.key_maker()
        data_sources = data_sources or []
        for data_source in data_sources:
            self._require_location_is_external(data_source)
            self._require_external_is_not_in_sql_storage(data_source)
        child_path = list(await self.path_segments()) + [key]
        # Keys become URL path segments and, for writable data, URL-quoted
        # directory names under the storage root. The ancestors are checked
        # too: a catalog may hold such a key.
        for segment in child_path:
            if not is_safe_key(segment):
                raise UnsafePath(
                    f"The key {segment!r} in the path /{'/'.join(child_path)} "
                    "cannot be used. A key must not be '.' or '..' or contain "
                    "'/'."
                )

        node = orm.Node(
            key=key,
            parent=self.node.id,
            metadata_=metadata,
            structure_family=structure_family,
            specs=specs or [],
        )
        async with self.context.session() as db:
            if access_tags:
                # Assigning AccessTag rows to the (many-to-many) relationship
                # creates the node_access_tags_association association rows on flush.
                node.access_tags = await _resolve_access_tags(db, access_tags)
            # Flush the node so collisions surface before storage initialization,
            # but do not commit it until its data sources are ready. If storage
            # initialization fails, closing the session rolls the node back.
            try:
                db.add(node)
                await db.flush()
            except IntegrityError as exc:
                if is_unique_violation(exc):
                    await db.rollback()
                    raise Collision(f"/{'/'.join(child_path)}")
                raise
            await db.refresh(node)
            for data_source in data_sources:
                if data_source.management != Management.external:
                    if structure_family == StructureFamily.container:
                        raise NotImplementedError(structure_family)
                    if data_source.mimetype is None:
                        data_source.mimetype = DEFAULT_CREATION_MIMETYPE[
                            data_source.structure_family
                        ]
                    if data_source.mimetype not in STORAGE_ADAPTERS_BY_MIMETYPE:
                        raise HTTPException(
                            status_code=415,
                            detail=(
                                f"The given data source mimetype, {data_source.mimetype}, "
                                "is not one that the Tiled server knows how to write."
                            ),
                        )
                    adapter_cls = STORAGE_ADAPTERS_BY_MIMETYPE[data_source.mimetype]
                    # Choose writable storage. Use the first writable storage item
                    # with a scheme that is supported by this adapter.
                    # For back-compat, if an adapter does not declare `supported_storage`
                    # assume it supports file-based storage only.
                    supported_storage = getattr(
                        adapter_cls, "supported_storage", lambda: {FileStorage}
                    )()
                    for storage in self.context.writable_storage.values():
                        if isinstance(storage, tuple(supported_storage)):
                            break
                    else:
                        raise RuntimeError(
                            f"The adapter {adapter_cls} supports storage types "
                            f"{[cls.__name__ for cls in supported_storage]} "
                            "but the only available storage types "
                            f"are {self.context.writable_storage.values()}."
                        )
                    data_source = await ensure_awaitable(
                        adapter_cls.init_storage,
                        storage,
                        data_source,
                        child_path,
                    )
                else:
                    if data_source.mimetype not in self.context.adapters_by_mimetype:
                        raise HTTPException(
                            status_code=HTTP_415_UNSUPPORTED_MEDIA_TYPE,
                            detail=(
                                f"The given data source mimetype, {data_source.mimetype}, "
                                "is not one that the Tiled server knows how to read."
                            ),
                        )

                if data_source.structure is None:
                    structure_id = None
                else:
                    # Obtain and hash the canonical (RFC 8785) representation of
                    # the JSON structure.
                    structure = _prepare_structure(
                        structure_family, data_source.structure
                    )
                    structure_id = compute_structure_id(structure)
                    statement = (
                        self.insert(orm.Structure).values(
                            id=structure_id,
                            structure=structure,
                        )
                    ).on_conflict_do_nothing(index_elements=["id"])
                    await db.execute(statement)
                data_source_orm = orm.DataSource(
                    structure_family=data_source.structure_family,
                    mimetype=data_source.mimetype,
                    management=data_source.management,
                    parameters=data_source.parameters,
                    properties=data_source.properties,
                    structure_id=structure_id,
                )
                db.add(data_source_orm)
                node.data_sources.append(data_source_orm)
                await db.flush()  # Get data_source_orm.id.
                if data_source.assets:
                    asset_ids = await self._put_assets(db, data_source.assets)
                    await db.execute(
                        insert(orm.DataSourceAssetAssociation),
                        [
                            {
                                "asset_id": asset_ids[asset.data_uri],
                                "data_source_id": data_source_orm.id,
                                "parameter": asset.parameter,
                                "num": asset.num,
                            }
                            for asset in data_source.assets
                        ],
                    )
            await db.commit()
            # Load with DataSources each DataSource's Structure.
            refreshed_node = (
                await db.execute(
                    select(orm.Node)
                    .filter(orm.Node.id == node.id)
                    .options(
                        selectinload(orm.Node.data_sources).selectinload(
                            orm.DataSource.structure
                        ),
                    )
                )
            ).scalar()
            if self.context.streaming_cache:
                # Include IDs assigned by database in response.
                data_sources_with_ids = []
                for data_source, data_source_orm in zip(
                    data_sources, refreshed_node.data_sources
                ):
                    ds = data_source.model_copy()
                    ds.id = data_source_orm.id
                    data_sources_with_ids.append(ds)

                # Notify subscribers of the *parent* node about the new child.
                sequence = await self.context.streaming_cache.incr_seq(self.node.id)
                message = {
                    "type": "container-child-created",
                    "sequence": sequence,
                    "timestamp": datetime.now().isoformat(),
                    "key": key,
                    "structure_family": structure_family,
                    "specs": [spec.model_dump() for spec in (specs or [])],
                    "metadata": metadata,
                    "data_sources": [d.model_dump() for d in data_sources_with_ids],
                    # JSON-serializable list of tag names.
                    "access_tags": [tag.name for tag in refreshed_node.access_tags],
                }

                # Cache data in Redis with a TTL, and publish
                # a notification about it.
                await self.context.streaming_cache.set(self.node.id, sequence, message)
            if self.context.webhook_dispatcher:
                await self.context.webhook_dispatcher.dispatch(
                    ContainerChildCreatedEvent(
                        timestamp=datetime.now(tz=UTC),
                        key=key,
                        structure_family=structure_family,
                        specs=[spec.model_dump() for spec in (specs or [])],
                        metadata=refreshed_node.metadata_ or {},
                        path=child_path,
                    ),
                    node_id=self.node.id,
                )
            return type(self)(self.context, refreshed_node)

    async def _put_assets(
        self, db: AsyncSession, assets, registered=frozenset()
    ) -> dict[str, int]:
        """Find the given assets, creating those that do not exist yet.

        Returns the id of each asset by its `data_uri`. The assets are handled
        together, in batches, so that the number of statements does not grow
        with the number of assets: a data source may have thousands of them.

        The locations in `registered` are those of assets that the data source
        already has. They are not judged again here.
        """
        # The locations come from the client when it registers external data.
        await self._require_readable(
            [asset.data_uri for asset in assets if asset.data_uri not in registered]
        )
        # If a location is given more than once, the first one counts.
        unique_assets = {}
        for asset in assets:
            unique_assets.setdefault(asset.data_uri, asset)
        unique_assets = list(unique_assets.values())

        table = orm.Asset.__table__
        asset_ids, resized = {}, []
        for start in range(0, len(unique_assets), ASSETS_BATCH_SIZE):
            batch = unique_assets[start : start + ASSETS_BATCH_SIZE]  # noqa: E203
            await db.execute(
                self.insert(table).on_conflict_do_nothing(index_elements=["data_uri"]),
                [
                    {
                        "data_uri": asset.data_uri,
                        "is_directory": asset.is_directory,
                        "size": asset.size,
                    }
                    for asset in batch
                ],
            )
            rows = await db.execute(
                select(table.c.id, table.c.data_uri, table.c.size).where(
                    table.c.data_uri.in_([asset.data_uri for asset in batch])
                )
            )
            sizes = {asset.data_uri: asset.size for asset in batch}
            for asset_id, data_uri, existing_size in rows:
                asset_ids[data_uri] = asset_id
                # Opportunistically refresh `size` on re-registration. This
                # backfills rows that predate `Asset.size` being populated by
                # the client and lets a re-`register` pick up changes when an
                # underlying file has been rewritten. We only act when the
                # caller supplied a non-null size to avoid clobbering a known
                # value with `None` (e.g. when re-registering through a path
                # that does not stat the file).
                size = sizes[data_uri]
                if size is not None and size != existing_size:
                    resized.append({"asset_id": asset_id, "new_size": size})
        if resized:
            await db.execute(
                update(table)
                .where(table.c.id == bindparam("asset_id"))
                .values(size=bindparam("new_size")),
                resized,
            )
        return asset_ids

    async def put_data_source(self, data_source, patch):
        # The location and parameters of a data source that this server
        # manages are its own. A client can change only what it registered.
        if data_source.management != Management.external:
            raise HTTPException(
                status_code=HTTP_403_FORBIDDEN,
                detail="Only an externally managed data source can be updated.",
            )
        self._require_external_is_not_in_sql_storage(data_source)
        # Obtain and hash the canonical (RFC 8785) representation of
        # the JSON structure.
        structure = _prepare_structure(
            data_source.structure_family, data_source.structure
        )
        structure_id = compute_structure_id(structure)
        statement = (
            self.insert(orm.Structure).values(
                id=structure_id,
                structure=structure,
            )
        ).on_conflict_do_nothing(index_elements=["id"])
        async with self.context.session() as db:
            await db.execute(statement)
            values = dict(
                structure_family=data_source.structure_family,
                mimetype=data_source.mimetype,
                management=data_source.management,
                parameters=data_source.parameters,
                properties=data_source.properties,
                structure_id=structure_id,
            )
            result = await db.execute(
                update(orm.DataSource)
                .where(orm.DataSource.id == data_source.id)
                # The id comes from the client. It must be a data source of
                # this node, which is the node the client may change.
                .where(orm.DataSource.node_id == self.node.id)
                .where(orm.DataSource.management == Management.external)
                .values(**values)
            )
            if result.rowcount == 0:
                raise HTTPException(
                    status_code=404,
                    detail=(
                        f"No externally managed data_source {data_source.id} "
                        "on this node."
                    ),
                )
            # Add assets and associate them with the data_source. An asset
            # that is already associated with it is left as it is. Its
            # location was judged when it was registered and is judged again
            # whenever it is read, so a client that sends all the assets with
            # every update has only the new ones looked at.
            registered = {
                data_uri: asset_id
                for data_uri, asset_id in await db.execute(
                    select(orm.Asset.data_uri, orm.Asset.id)
                    .join(
                        orm.DataSourceAssetAssociation,
                        orm.DataSourceAssetAssociation.asset_id == orm.Asset.id,
                    )
                    .where(
                        orm.DataSourceAssetAssociation.data_source_id == data_source.id
                    )
                )
            }
            asset_ids = await self._put_assets(
                db, data_source.assets, registered=registered.keys()
            )
            associated = set(registered.values())
            associations = []
            for asset in data_source.assets:
                asset_id = asset_ids[asset.data_uri]
                if asset_id not in associated:
                    associated.add(asset_id)
                    associations.append(
                        {
                            "asset_id": asset_id,
                            "data_source_id": data_source.id,
                            "parameter": asset.parameter,
                            "num": asset.num,
                        }
                    )
            if associations:
                await db.execute(insert(orm.DataSourceAssetAssociation), associations)

            await db.commit()
        # Live-streaming updates for `put_data_source` are only defined
        # for array structures (`array-ref` messages carry a shape,
        # so subscribers can build a slice URI).
        if (
            self.context.streaming_cache
            and data_source.structure_family == StructureFamily.array
        ):
            sequence = await self.context.streaming_cache.incr_seq(self.node.id)
            metadata = {
                "type": "array-ref",
                "sequence": sequence,
                "timestamp": datetime.now().isoformat(),
                "data_source": data_source.model_dump(),
                "patch": patch.model_dump() if patch else None,
                "shape": structure["shape"],
            }

            # Cache data in Redis with a TTL, and publish
            # a notification about it.
            await self.context.streaming_cache.set(self.node.id, sequence, metadata)

    async def revisions(self, offset: int = 0, limit=None):
        async with self.context.session() as db:
            revision_orms = (
                await db.execute(
                    select(orm.Revision)
                    .where(orm.Revision.node_id == self.node.id)
                    .order_by(orm.Revision.revision_number)
                    .offset(offset)
                    .limit(limit)
                )
            ).all()
            return [Revision.from_orm(o[0]) for o in revision_orms]

    async def revisions_with_count(self, offset: int = 0, limit=None):
        """Return a page of revisions and the total revision count.

        Uses a single windowed query so the count is consistent with the
        page and requires only one database round-trip.  If the page is
        empty (either because there are no revisions or because ``offset``
        is past the end), a follow-up ``COUNT`` runs in the same session
        to obtain an accurate total.
        """
        async with self.context.session() as db:
            rows = (
                await db.execute(
                    select(orm.Revision, func.count().over().label("_total"))
                    .where(orm.Revision.node_id == self.node.id)
                    .order_by(orm.Revision.revision_number)
                    .offset(offset)
                    .limit(limit)
                )
            ).all()
            if rows:
                revisions = [Revision.from_orm(row[0]) for row in rows]
                total = rows[0]._total
            else:
                revisions = []
                # Window functions emit no rows when the SELECT is empty, so fall back
                # to a plain COUNT to distinguish "no revisions" from "offset past end".
                total = (
                    await db.execute(
                        select(func.count())
                        .select_from(orm.Revision)
                        .where(orm.Revision.node_id == self.node.id)
                    )
                ).scalar_one()
        return revisions, total

    async def delete(self, recursive=False, external_only=True):
        """Delete the Node, its descendants, and associated DataSources and Assets

        Any DataSources belonging to this Node and any Assets associated (only) with
        those DataSources will also be deleted. Assets shared with other Nodes will
        be retained.

        If `recursive` is True, delete all Nodes beneath this Node in the tree.

        If `external_only` is True, refuse to delete if any internally-managed
        data sources are present in the subtree.

        Parameters
        ----------
        recursive : bool, optional
            Safety check: if False, refuse to delete if the Node has any children.
        external_only : bool, optional
            Safety check: if True, refuse to delete if any internally-managed data
            sources are present in the subtree.

        Returns
        -------
        int
            The number of Asset records deleted.
        """

        async with self.context.session() as db:
            # Safety check: non-recursive delete must have no children
            if not recursive:
                has_children_stmt = select(
                    exists(
                        select(1)
                        .select_from(orm.NodesClosure)
                        .where(
                            orm.NodesClosure.ancestor == self.node.id,
                            orm.NodesClosure.descendant != self.node.id,
                        )
                    )
                )
                if (await db.execute(has_children_stmt)).scalar():
                    raise Conflicts(
                        "Cannot delete a node that is not empty. "
                        "Delete its contents first or pass `recursive=True`."
                    )

            # Affected nodes CTE
            affected_nodes_cte = (
                select(orm.NodesClosure.descendant)
                .where(orm.NodesClosure.ancestor == self.node.id)
                .cte("affected_nodes")
            )

            # Safety check: refuse to delete any internally-managed data sources
            if external_only:
                int_asset_exists_stmt = select(
                    exists(
                        select(1)
                        .select_from(orm.DataSource)
                        .where(
                            orm.DataSource.node_id.in_(
                                select(affected_nodes_cte.c.descendant)
                            ),
                            orm.DataSource.management != Management.external,
                        )
                    )
                )
                if (await db.execute(int_asset_exists_stmt)).scalar():
                    raise WouldDeleteData(
                        "Some items in this tree are internally managed. "
                        "Deleting the records will also delete the underlying data files. "
                        "If you want to delete them, pass external_only=False."
                    )

            # Find storage database entries that can be deleted (without deleting the
            # entire storage DB asset)
            deleted_from_storage_stmt = (
                select(
                    orm.Asset.id,
                    orm.Asset.data_uri,
                    # keep only table_name and dataset_id from parameters
                    orm.DataSource.parameters["table_name"].label("table_name"),
                    orm.DataSource.parameters["dataset_id"].label("dataset_id"),
                )
                .select_from(orm.DataSourceAssetAssociation)
                .join(
                    orm.DataSource,
                    orm.DataSource.id == orm.DataSourceAssetAssociation.data_source_id,
                )
                .join(
                    orm.NodesClosure,
                    orm.NodesClosure.descendant == orm.DataSource.node_id,
                )
                .join(
                    orm.Asset,
                    orm.Asset.id == orm.DataSourceAssetAssociation.asset_id,
                )
                .where(orm.NodesClosure.ancestor == self.node.id)
                # The rows of a table are the server's to remove only if the
                # server wrote them.
                .where(orm.DataSource.management != Management.external)
                # Select only data sources related to storage DBs
                .where(
                    or_(
                        *(
                            orm.Asset.data_uri.startswith(scheme)
                            for scheme in SQL_STORAGE_SCHEMES
                        )
                    )
                )
                .distinct()
            )
            deleted_from_storage = (await db.execute(deleted_from_storage_stmt)).all()

            # Delete Asset records from the table: This will delete all assets that are
            # referenced in the subtree, but only if they are not referenced elsewhere.
            if self.context.engine.dialect.name == "postgresql":
                delete_assets_stmt = text(
                    """
            WITH deletable_assets AS (
                SELECT DISTINCT
                    daa.asset_id AS id,
                    ds.management AS management
                FROM data_source_asset_association daa
                JOIN data_sources ds ON ds.id = daa.data_source_id
                JOIN nodes_closure nc ON nc.descendant = ds.node_id
                WHERE nc.ancestor = :node_id
                AND NOT EXISTS (
                    SELECT 1
                    FROM data_source_asset_association daa2
                    JOIN data_sources ds2 ON ds2.id = daa2.data_source_id
                    WHERE daa2.asset_id = daa.asset_id
                    AND NOT EXISTS (
                        SELECT 1
                        FROM nodes_closure nc2
                        WHERE nc2.ancestor = :node_id
                        AND nc2.descendant = ds2.node_id
                    )
                )
            )
            DELETE FROM assets
            USING deletable_assets AS da
            WHERE assets.id = da.id
            RETURNING assets.id, assets.data_uri, assets.is_directory, da.management;
                    """
                )
                # Grant this transaction more work memory. set_config(..., is_local=true)
                # is SET LOCAL: it reverts at commit/rollback and affects nothing else.
                await db.execute(
                    text("SELECT set_config('work_mem', :mem, true)").bindparams(
                        mem=DELETE_ASSETS_WORK_MEM
                    )
                )
                deleted_asset_records = (
                    await db.execute(delete_assets_stmt.params(node_id=self.node.id))
                ).all()
            else:
                deletable_assets_stmt = (
                    select(
                        orm.Asset.id,
                        orm.Asset.data_uri,
                        orm.Asset.is_directory,
                        orm.DataSource.management,
                    )
                    .select_from(orm.DataSourceAssetAssociation)
                    .join(
                        orm.Asset,
                        orm.Asset.id == orm.DataSourceAssetAssociation.asset_id,
                    )
                    .join(
                        orm.DataSource,
                        orm.DataSource.id
                        == orm.DataSourceAssetAssociation.data_source_id,
                    )
                    .where(
                        # Asset is referenced by at least one data source in the affected nodes
                        orm.DataSource.node_id.in_(
                            select(affected_nodes_cte.c.descendant)
                        )
                    )
                    .where(
                        # Asset is NOT referenced by any data source outside the affected nodes
                        ~exists(
                            select(1)
                            .select_from(orm.DataSourceAssetAssociation)
                            .join(orm.DataSource)
                            .where(
                                orm.DataSourceAssetAssociation.asset_id == orm.Asset.id,
                                orm.DataSource.node_id.notin_(
                                    select(affected_nodes_cte.c.descendant)
                                ),
                            )
                            # Treat Asset as coming from the outer query
                            .correlate(orm.Asset)
                        )
                    )
                    .distinct()  # may be needed if multiple data_sources point to the same asset
                )

                # Gather asset records before deleting them, recombine parameters
                deleted_asset_records = (await db.execute(deletable_assets_stmt)).all()

                # Now delete the gathered assets, if any
                if asset_ids := set(record[0] for record in deleted_asset_records):
                    await db.execute(
                        delete(orm.Asset).where(orm.Asset.id.in_(asset_ids))
                    )

            # Delete Nodes (deletes all descendants and closure entries via cascade)
            await db.execute(
                delete(orm.Node)
                .where(orm.Node.id.in_(select(affected_nodes_cte.c.descendant)))
                .where(orm.Node.parent.isnot(None))
            )
            await db.commit()

        # Physical deletion -- outside database transaction
        # Delete assets backed by files and blobs written by Tiled
        for asset_id, data_uri, is_directory, management in deleted_asset_records:
            if management != Management.external:
                self._delete_managed_asset(data_uri, is_directory=is_directory)
        # Delete storage database entries (management == writable, always)
        for asset_id, data_uri, table_name, dataset_id in deleted_from_storage:
            self._delete_managed_asset(
                data_uri, table_name=table_name, dataset_id=dataset_id
            )

        return len(set(record[0] for record in deleted_asset_records))

    async def delete_asset(self, asset_id, external_only=True):
        """Dissociate a single Asset from this Node and delete it if unreferenced.

        The association(s) between this Node's DataSource(s) and the Asset with
        the given `asset_id` are removed. If, afterward, the Asset is no longer
        referenced by any DataSource (belonging to any Node), the Asset record
        is deleted; and, if it is internally managed, the underlying data (file,
        directory, or object) is deleted as well.

        If the Asset is still referenced by other Nodes/DataSources, only the
        association with this Node is removed; the Asset record and its
        underlying data are retained.

        Externally managed Assets are never physically deleted, even if unreferenced.

        The Asset of an SQL-backed table is the storage database itself, shared by all
        such tables; it cannot be deleted for one node (raises `Conflicts`).
        Delete the node to remove its rows.

        Parameters
        ----------
        asset_id : int
            The id of the Asset to dissociate/delete.
        external_only : bool, optional
            Safety check: if True (the default), refuse to delete an
            internally-managed Asset (raises `WouldDeleteData`). Pass False to
            allow deletion of the underlying data.

        Returns
        -------
        dict or None
            None if this Node has no Asset with the given id. Otherwise a
            summary dict with keys `asset_deleted` and `data_deleted` (bools).
        """
        async with self.context.session() as db:
            info_stmt = (
                select(
                    orm.DataSourceAssetAssociation.data_source_id,
                    orm.DataSource.management,
                    orm.Asset.data_uri,
                )
                .select_from(orm.DataSourceAssetAssociation)
                .join(
                    orm.DataSource,
                    orm.DataSource.id == orm.DataSourceAssetAssociation.data_source_id,
                )
                .join(
                    orm.Asset, orm.Asset.id == orm.DataSourceAssetAssociation.asset_id
                )
                .where(orm.DataSource.node_id == self.node.id)
                .where(orm.DataSourceAssetAssociation.asset_id == asset_id)
            )
            rows = (await db.execute(info_stmt)).all()
            if not rows:
                return None  # This Node has no such Asset.

            # For a SQL-backed table, the Asset is the storage database, shared
            # by every such table on this server, and the node's data are rows
            # in one of its tables. Dissociating the node from the database is
            # not a meaningful operation: the Asset stays (other nodes use it),
            # and the rows would be left behind with nothing referring to them.
            # Deleting the node removes the rows, instead.
            if urlparse(rows[0].data_uri).scheme in SQL_STORAGE_SCHEMES:
                raise Conflicts(
                    "This asset is the storage database shared by all SQL-backed "
                    "tables on this server, so it cannot be deleted for one node. "
                    "Delete the node instead to remove its data."
                )

            # Safety check: refuse to delete internally-managed data unless the
            # caller explicitly opts in. Treat the Asset as internally managed
            # if ANY DataSource on this Node that references it is internally managed.
            is_internal = any(row.management != Management.external for row in rows)
            if external_only and is_internal:
                raise WouldDeleteData(
                    "This asset is internally managed. Deleting it would also "
                    "delete the underlying data. If you want to delete it, pass "
                    "external_only=False."
                )

            # Dissociate: remove the association(s) to this Node's DataSource(s).
            data_source_ids = {row.data_source_id for row in rows}
            await db.execute(
                delete(orm.DataSourceAssetAssociation)
                .where(orm.DataSourceAssetAssociation.asset_id == asset_id)
                .where(
                    orm.DataSourceAssetAssociation.data_source_id.in_(data_source_ids)
                )
            )

            # Delete the Asset record only if it is no longer referenced by any
            # DataSource (belonging to any Node). The existence check is folded
            # into the DELETE, so this is a single round-trip instead of an
            # EXISTS query followed by a DELETE. RETURNING yields the
            # physical-location fields only when the row is actually deleted.
            deleted = (
                await db.execute(
                    delete(orm.Asset)
                    .where(orm.Asset.id == asset_id)
                    .where(
                        ~exists(
                            select(1)
                            .select_from(orm.DataSourceAssetAssociation)
                            .where(orm.DataSourceAssetAssociation.asset_id == asset_id)
                        )
                    )
                    .returning(orm.Asset.data_uri, orm.Asset.is_directory)
                )
            ).first()
            asset_deleted = deleted is not None

            await db.commit()

        # Delete the underlying data only if the Asset record was removed AND it
        # is internally managed. (Externally managed data is never deleted).
        data_deleted = False
        if asset_deleted and is_internal:
            data_uri, is_directory = deleted
            await anyio.to_thread.run_sync(
                partial(self._delete_managed_asset, data_uri, is_directory=is_directory)
            )
            data_deleted = True

        return {"asset_deleted": asset_deleted, "data_deleted": data_deleted}

    async def delete_revision(self, number):
        async with self.context.session() as db:
            result = await db.execute(
                delete(orm.Revision)
                .where(orm.Revision.node_id == self.node.id)
                .where(orm.Revision.revision_number == number)
            )
            if result.rowcount == 0:
                # TODO Abstract this from FastAPI?
                raise HTTPException(
                    status_code=HTTP_404_NOT_FOUND,
                    detail=f"No revision {number} for node {self.node.id}",
                )
            assert result.rowcount == 1, (
                f"Deletion would affect {result.rowcount} rows; rolling back"
            )
            await db.commit()

    async def replace_metadata(
        self, metadata=None, specs=None, access_tags=None, *, drop_revision=False
    ):
        values = {}
        if metadata is not None:
            # Trailing underscore in 'metadata_' avoids collision with
            # SQLAlchemy reserved word 'metadata'.
            values["metadata_"] = metadata
        if specs is not None:
            values["specs"] = specs
        async with self.context.session() as db:
            if not drop_revision:
                current = (
                    await db.execute(
                        select(orm.Node).where(orm.Node.id == self.node.id)
                    )
                ).scalar_one()
                next_revision_number = 1 + (
                    (
                        await db.execute(
                            select(func.max(orm.Revision.revision_number)).where(
                                orm.Revision.node_id == self.node.id
                            )
                        )
                    ).scalar_one()
                    or 0
                )
                revision = orm.Revision(
                    # Trailing underscore in 'metadata_' avoids collision with
                    # SQLAlchemy reserved word 'metadata'.
                    metadata_=current.metadata_,
                    specs=current.specs,
                    node_id=current.id,
                    revision_number=next_revision_number,
                )
                db.add(revision)
            if values:
                await db.execute(
                    update(orm.Node).where(orm.Node.id == self.node.id).values(**values)
                )
            if access_tags is not None:
                # Replace the node's tag set: drop existing association rows
                # and insert one per (deduplicated) tag name.
                await db.execute(
                    delete(orm.NodeAccessTagAssociation).where(
                        orm.NodeAccessTagAssociation.node_id == self.node.id
                    )
                )
                for tag in await _resolve_access_tags(
                    db, normalize_access_tags(access_tags)
                ):
                    db.add(
                        orm.NodeAccessTagAssociation(
                            node_id=self.node.id, tag_id=tag.id
                        )
                    )
            await db.commit()
            # Upon successful update, inform websocket subscribers through redis
            if self.context.streaming_cache:
                sequence = await self.context.streaming_cache.incr_seq(self.node.parent)
                message = {
                    "type": "container-child-metadata-updated",
                    "key": self.node.key,
                    "sequence": sequence,
                    "timestamp": datetime.now().isoformat(),
                    "specs": [spec.model_dump() for spec in (specs or [])],
                    "metadata": metadata,
                }
                if not drop_revision:
                    message["revision_number"] = next_revision_number
                await self.context.streaming_cache.set(
                    self.node.parent, sequence, message
                )
            if self.context.webhook_dispatcher:
                segments = list(await self.path_segments())
                # Determine the effective metadata after the update.  When
                # metadata was not part of this call we fall back to the
                # pre-update value captured in `current` (available whenever
                # drop_revision=False) or to the cached node attribute.
                if metadata is not None:
                    effective_metadata = metadata
                elif not drop_revision:
                    effective_metadata = current.metadata_ or {}
                else:
                    effective_metadata = self.node.metadata_ or {}
                # Determine the effective specs after the update.
                effective_specs = (
                    specs
                    if specs is not None
                    else (current.specs if not drop_revision else self.node.specs) or []
                )
                ev = ContainerChildMetadataUpdatedEvent(
                    timestamp=datetime.now(tz=UTC),
                    key=self.node.key,
                    specs=[spec.model_dump() for spec in effective_specs],
                    metadata=effective_metadata,
                    path=segments,
                )
                await self.context.webhook_dispatcher.dispatch(
                    ev,
                    node_id=self.node.id,
                )

    async def close_stream(self):
        if self.context.streaming_cache:
            await self.context.streaming_cache.close(self.node.id)
        if self.context.webhook_dispatcher:
            segments = list(await self.path_segments())
            await self.context.webhook_dispatcher.dispatch(
                StreamClosedEvent(
                    timestamp=datetime.now(tz=UTC),
                    key=self.node.key,
                    path=segments,
                ),
                # Pass the stream node's own id so that webhooks registered
                # directly on this node are included in the ancestor walk.
                node_id=self.node.id,
            )

    def make_ws_handler(self, websocket, formatter, uri):
        schema = self.make_ws_schema()
        return self.context.streaming_cache.make_ws_handler(
            websocket, formatter, uri, self.node.id, schema
        )


class CatalogContainerAdapter(CatalogNodeAdapter):
    @property
    def _is_default_sort(self) -> bool:
        """True when no user-specified sort key is active.

        Cursor-based pagination is only correct when the ORDER BY is purely
        id ASC or id DESC — i.e. the default.  Any custom leading sort key
        changes the row order in a way that the id-only cursor cannot track.
        """
        return all(key == "" for key, _ in self.sorting)

    def _apply_cursor_pagination(self, statement, cursor, limit):
        """Apply cursor-based filtering, ordering, and limit to a statement.

        Returns the modified statement. Callers must still execute it and trim
        the extra row used to detect whether a next page exists.
        Only call this when cursor is None (first page) or a valid cursor id.
        Do not call this for offset-based pagination — use keys_range/items_range instead.

        The default ORDER BY is `id` ASC (or DESC); the cursor condition
        `id > cursor` (or `id < cursor`) is therefore exact with no need
        for a secondary column.
        """
        if cursor is not None:
            if self.default_sorting_direction == 1:
                statement = statement.filter(orm.Node.id > cursor)
            else:
                statement = statement.filter(orm.Node.id < cursor)
        statement = self.apply_conditions(statement).order_by(*self.order_by_clauses)
        if limit is not None:
            statement = statement.limit(limit + 1)
        return statement

    async def keys_page(
        self,
        cursor: int | None = None,
        limit: int | None = None,
    ):
        """Return a page of keys and the cursor for the next page.

        Parameters
        ----------
        cursor : int, optional
            The id of the last item on the previous page.
        limit : int, optional
            The maximum number of items to return in the page. If None, return all remaining items.

        Only valid for the default sort order; raises ValueError otherwise.
        External callers should use `keys_range(offset, limit)` instead.
        """
        if cursor is not None and not self._is_default_sort:
            raise ValueError(
                "page[cursor] is not supported with non-default sort orders"
            )

        # Case 1: Node has external data sources -- delegate to the associated adapter
        if self.node.data_sources:
            keys = (await self.get_adapter()).keys()
            if self.default_sorting_direction == -1:
                keys = reversed(keys)
            start = (cursor + 1) if cursor is not None else 0
            keys, next_offset = slice_by_offset(keys, offset=start, limit=limit)
            next_cursor = None if next_offset is None else next_offset - 1
            return keys, next_cursor

        # Case 2: No external data sources -- query the database directly
        if limit == 0:
            return [], None

        statement = select(orm.Node.key, orm.Node.id)
        statement = self._scope_statement(statement)
        statement = self._apply_cursor_pagination(statement, cursor, limit)

        async with self.context.session() as db:
            rows = (await db.execute(statement)).all()

        next_cursor = None
        if (limit is not None) and (len(rows) > limit):
            rows.pop()
            if self._is_default_sort:
                next_cursor = rows[-1][1]

        if self.deep:
            relative_keys = await self.relative_keys_for_ids([row[1] for row in rows])
            return [relative_keys[row[1]] for row in rows], next_cursor
        return [row[0] for row in rows], next_cursor

    async def keys_range(self, offset: int = 0, limit: int | None = None):
        """Return a list of keys, starting at `offset` up to `limit`.

        The server uses `keys_page()` internally for cursor-based pagination.
        """
        if self.node.data_sources:
            keys = (await self.get_adapter()).keys()
            if self.default_sorting_direction == -1:
                keys = reversed(keys)
            keys, _ = slice_by_offset(keys, offset=offset, limit=limit)
            return keys

        if limit == 0:
            return []

        statement = select(orm.Node.key, orm.Node.id)
        statement = self._scope_statement(statement)
        if offset:
            statement = statement.offset(offset)
        statement = self.apply_conditions(statement).order_by(*self.order_by_clauses)
        if limit is not None:
            statement = statement.limit(limit)

        async with self.context.session() as db:
            rows = (await db.execute(statement)).all()

        if self.deep:
            relative_keys = await self.relative_keys_for_ids([row[1] for row in rows])
            return [relative_keys[row[1]] for row in rows]
        return [row[0] for row in rows]

    async def items_page(
        self,
        cursor: int | None = None,
        limit: int | None = None,
    ):
        """Return a page of (key, adapter) pairs and the cursor for the next page.

        Parameters
        ----------
        cursor : int, optional
            The id of the last item on the previous page.
        limit : int, optional
            The maximum number of items to return in the page. If None, return all remaining items.

        Only valid for the default sort order; raises ValueError otherwise.
        External callers should use `items_range(offset, limit)` instead.
        """
        if cursor is not None and not self._is_default_sort:
            raise ValueError(
                "page[cursor] is not supported with non-default sort orders"
            )

        # Case 1: Node has external data sources -- delegate to the associated adapter
        if self.node.data_sources:
            items = (await self.get_adapter()).items()
            if self.default_sorting_direction == -1:
                items = reversed(items)
            start = (cursor + 1) if cursor is not None else 0
            items, next_offset = slice_by_offset(items, offset=start, limit=limit)
            next_cursor = None if next_offset is None else next_offset - 1
            return items, next_cursor

        # Case 2: No external data sources -- query the database directly
        if limit == 0:
            return [], None

        statement = self._scope_statement(select(orm.Node))
        statement = self._apply_cursor_pagination(statement, cursor, limit)

        async with self.context.session() as db:
            nodes = (await db.execute(statement)).scalars().all()

        next_cursor = None
        if (limit is not None) and (len(nodes) > limit):
            nodes.pop()
            if self._is_default_sort:
                next_cursor = nodes[-1].id

        relative_keys = (
            await self.relative_keys_for_ids([node.id for node in nodes])
            if self.deep
            else {}
        )
        return (
            [
                (
                    relative_keys[node.id] if self.deep else node.key,
                    STRUCTURES[node.structure_family](self.context, node),
                )
                for node in nodes
            ],
            next_cursor,
        )

    async def items_range(self, offset: int = 0, limit: int | None = None):
        """Return a list of (key, adapter) pairs, starting at `offset` up to `limit`.

        The server uses `items_page()` internally for cursor-based pagination.
        """
        if self.node.data_sources:
            items = (await self.get_adapter()).items()
            if self.default_sorting_direction == -1:
                items = reversed(items)
            items, _ = slice_by_offset(items, offset=offset, limit=limit)
            return items

        if limit == 0:
            return []

        statement = self._scope_statement(select(orm.Node))
        if offset:
            statement = statement.offset(offset)
        statement = self.apply_conditions(statement).order_by(*self.order_by_clauses)
        if limit is not None:
            statement = statement.limit(limit)

        async with self.context.session() as db:
            nodes = (await db.execute(statement)).scalars().all()

        relative_keys = (
            await self.relative_keys_for_ids([node.id for node in nodes])
            if self.deep
            else {}
        )
        return [
            (
                relative_keys[node.id] if self.deep else node.key,
                STRUCTURES[node.structure_family](self.context, node),
            )
            for node in nodes
        ]

    async def cursor_for_offset(self, offset: int) -> int | None:
        """Return the id of the node just before the given offset, for cursor pagination.

        Returns None when cursor pagination is not applicable:
        - offset is 0 (first page — no previous item)
        - a non-default sort is active (cursor correctness requires default sort)
        """
        if offset == 0 or not self._is_default_sort:
            return None

        if self.node.data_sources:
            # For nodes with external data sources the adapter manages its own
            # iteration order and conditions are not applied at the DB level
            # (see keys_page/items_page data_sources path). The offset is
            # used as a positional index directly into the adapter's sequence,
            # so offset - 1 is the correct "previous item" cursor here.
            return offset - 1

        statement = self._scope_statement(select(orm.Node.id))
        statement = self.apply_conditions(statement).order_by(*self.order_by_clauses)
        statement = statement.offset(offset - 1).limit(1)

        async with self.context.session() as db:
            row = (await db.execute(statement)).first()

        return row[0] if row is not None else None

    async def read(self, *args, **kwargs):
        if not self.node.data_sources:
            fields = kwargs.get("fields")
            if fields:
                return self.search(KeysFilter(fields))
            return self
        return await ensure_awaitable((await self.get_adapter()).read, *args, **kwargs)

    def make_ws_schema(self):
        return {"type": "container-schema", "version": 1}


class CatalogArrayAdapter(CatalogNodeAdapter):
    async def _assets_recently_modified(self) -> bool | None:
        """Report whether a backing asset was modified within the freshness window.

        Returns `True` if at least one backing asset was modified within
        `ARRAY_NOT_READY_WINDOW` seconds (an append is likely in progress),
        `False` if backing assets exist but none were recently modified (the
        data appears to be at rest), or `None` if freshness cannot be
        determined for any asset (for example, an unsupported URI scheme or an
        asset that cannot be stat'd).
        """
        try:
            data_sources = await self.data_sources(include_assets=True)
        except Exception:
            return None
        now = time.time()
        found = False
        for data_source in data_sources:
            for asset in data_source.assets:
                try:
                    mtime = mtime_from_uri(asset.data_uri)
                except (OSError, ValueError):
                    continue
                found = True
                if now - mtime < ARRAY_NOT_READY_WINDOW:
                    return True
        return False if found else None

    async def read(self, *args, **kwargs):
        if not self.node.data_sources:
            fields = kwargs.get("fields")
            if fields:
                return self.search(KeysFilter(fields))
            return self
        # Try lazy per-frame resolution for a plain slice read (no field
        # selection). Falls back to the full adapter build if not applicable.
        try:
            if "fields" not in kwargs:
                slice_ = args[0] if args else kwargs.get("slice", ...)
                adapter = await self._get_lazy_adapter(slice=slice_)
                if adapter is not None:
                    return await ensure_awaitable(adapter.read, *args, **kwargs)
            return await ensure_awaitable(
                (await self.get_adapter()).read, *args, **kwargs
            )
        except DataNotReadyError as err:
            if (await self._assets_recently_modified()) is False:
                raise IncompatibleShapeError(str(err)) from err
            raise

    async def read_block(self, *args, **kwargs):
        try:
            block = args[0] if args else kwargs.get("block")
            if block is not None:
                adapter = await self._get_lazy_adapter(block=block)
                if adapter is not None:
                    return await ensure_awaitable(adapter.read_block, *args, **kwargs)
            return await ensure_awaitable(
                (await self.get_adapter()).read_block, *args, **kwargs
            )
        except DataNotReadyError as err:
            if (await self._assets_recently_modified()) is False:
                raise IncompatibleShapeError(str(err)) from err
            raise

    async def _stream(self, media_type, entry, body, shape, block=None, offset=None):
        sequence = await self.context.streaming_cache.incr_seq(self.node.id)
        metadata = {
            "type": "array-data",
            "sequence": sequence,
            "timestamp": datetime.now().isoformat(),
            "mimetype": media_type,
            "shape": shape,
            "offset": offset,
            "block": block,
        }

        await self.context.streaming_cache.set(
            self.node.id, sequence, metadata, payload=body
        )

    def make_ws_schema(self):
        return {
            "type": "array-schema",
            "version": 1,
            "data_type": dataclasses.asdict(self.structure().data_type),
        }

    async def write(self, media_type, deserializer, entry, body, persist=True):
        if persist:
            self._require_managed_data()
        shape = entry.structure().shape
        if self.context.streaming_cache:
            await self._stream(media_type, entry, body, shape)
        if not persist:
            return None
        if entry.structure_family == "array":
            dtype = entry.structure().data_type.to_numpy_dtype()
            data = await ensure_awaitable(deserializer, body, dtype, shape)
        elif entry.structure_family == "sparse":
            data = await ensure_awaitable(deserializer, body)
        elif entry.structure_family == "ragged":
            data = await ensure_awaitable(deserializer, body, entry.structure())
        else:
            raise NotImplementedError(entry.structure_family)
        return await ensure_awaitable((await self.get_adapter()).write, data)

    async def write_block(
        self, block, media_type, deserializer, entry, body, persist=True
    ):
        if persist:
            self._require_managed_data()
        shape = block.shape_from_chunks(entry.structure().chunks)
        if self.context.streaming_cache:
            await self._stream(media_type, entry, body, shape, block=block)
        if not persist:
            return None
        if entry.structure_family == "array":
            dtype = entry.structure().data_type.to_numpy_dtype()
            data = await ensure_awaitable(deserializer, body, dtype, shape)
        elif entry.structure_family == "sparse":
            data = await ensure_awaitable(deserializer, body)
        else:
            raise NotImplementedError(entry.structure_family)
        return await ensure_awaitable(
            (await self.get_adapter()).write_block, data, block
        )

    async def patch(
        self, shape, offset, extend, media_type, deserializer, entry, body, persist=True
    ):
        if persist:
            self._require_managed_data()
        if self.context.streaming_cache:
            await self._stream(media_type, entry, body, shape, offset=offset)
        if not persist:
            return entry.structure()
        dtype = entry.structure().data_type.to_numpy_dtype()
        data = await ensure_awaitable(deserializer, body, dtype, shape)
        # assumes a single DataSource (currently only supporting zarr)
        async with self.context.session() as db:
            new_shape_and_chunks = await ensure_awaitable(
                (await self.get_adapter()).patch, data, offset, extend
            )
            node = await db.get(orm.Node, self.node.id)
            if len(node.data_sources) != 1:
                raise NotImplementedError("Only handles one data source")
            data_source = node.data_sources[0]
            structure_row = await db.get(orm.Structure, data_source.structure_id)
            # Get the current structure row, update the shape, and write it back
            structure_dict = copy.deepcopy(structure_row.structure)
            structure_dict["shape"], structure_dict["chunks"] = new_shape_and_chunks
            new_structure_id = compute_structure_id(structure_dict)
            statement = (
                self.insert(orm.Structure)
                .values(
                    id=new_structure_id,
                    structure=structure_dict,
                )
                .on_conflict_do_nothing(index_elements=["id"])
            )
            await db.execute(statement)
            new_structure = await db.get(orm.Structure, new_structure_id)
            data_source.structure = new_structure
            data_source.structure_id = new_structure_id
            db.add(data_source)
            await db.commit()
            return structure_dict


class CatalogAwkwardAdapter(CatalogNodeAdapter):
    async def read(self, *args, **kwargs):
        return await ensure_awaitable((await self.get_adapter()).read, *args, **kwargs)

    async def read_buffers(self, *args, **kwargs):
        return await ensure_awaitable(
            (await self.get_adapter()).read_buffers, *args, **kwargs
        )

    async def write(self, *args, **kwargs):
        self._require_managed_data()
        return await ensure_awaitable((await self.get_adapter()).write, *args, **kwargs)


class CatalogBytesAdapter(CatalogNodeAdapter):
    # Bytes nodes serve their content via /asset/bytes, not through a
    # structure-family endpoint, so this adapter inherits CatalogNodeAdapter
    # unchanged. The class exists to anchor the family in STRUCTURES so
    # registration produces an instance of the right type.
    pass


class CatalogRaggedAdapter(CatalogArrayAdapter):
    def make_ws_schema(self):
        return {
            "type": "ragged-schema",
            "version": 1,
            "data_type": dataclasses.asdict(self.structure().data_type),
        }

    async def _stream(self, media_type, entry, body, shape, block=None, offset=None):
        sequence = await self.context.streaming_cache.incr_seq(self.node.id)
        metadata = {
            "type": "ragged-data",
            "sequence": sequence,
            "timestamp": datetime.now().isoformat(),
            "mimetype": media_type,
            "shape": shape,
            "offset": offset,
            "block": block,
        }
        await self.context.streaming_cache.set(
            self.node.id, sequence, metadata, payload=body
        )

    async def write_block(
        self, block, media_type, deserializer, entry, body, persist=True
    ):
        if persist:
            self._require_managed_data()
        # Unlike regular arrays, ragged structures have variable-length
        # dimensions (None) so we cannot compute a per-block shape via
        # block.shape_from_chunks(). Stream the full structure shape instead.
        if self.context.streaming_cache:
            await self._stream(
                media_type, entry, body, entry.structure().shape, block=block
            )
        if not persist:
            return None
        data = await ensure_awaitable(deserializer, body, entry.structure())
        return await ensure_awaitable(
            (await self.get_adapter()).write_block, data, block
        )

    async def patch(
        self, shape, offset, extend, media_type, deserializer, entry, body, persist=True
    ):
        if persist:
            self._require_managed_data()
        if self.context.streaming_cache:
            await self._stream(media_type, entry, body, shape, offset=offset)
        if not persist:
            return entry.structure()
        data = await ensure_awaitable(deserializer, body, entry.structure())

        async with self.context.session() as db:
            new_structure = await ensure_awaitable(
                (await self.get_adapter()).patch, data, offset, extend
            )
            node = await db.get(orm.Node, self.node.id)
            if len(node.data_sources) != 1:
                raise NotImplementedError("Only handles one data source")
            data_source = node.data_sources[0]
            structure_row = await db.get(orm.Structure, data_source.structure_id)

            # Get the current structure row, update the shape, and write it back
            structure_dict = copy.deepcopy(structure_row.structure)
            structure_dict["shape"], structure_dict["chunks"] = (
                new_structure.shape,
                new_structure.chunks,
            )
            new_structure_id = compute_structure_id(structure_dict)
            statement = (
                self.insert(orm.Structure)
                .values(
                    id=new_structure_id,
                    structure=structure_dict,
                )
                .on_conflict_do_nothing(index_elements=["id"])
            )
            await db.execute(statement)
            new_structure = await db.get(orm.Structure, new_structure_id)
            data_source.structure = new_structure
            data_source.structure_id = new_structure_id
            db.add(data_source)
            await db.commit()

            return structure_dict


class CatalogSparseAdapter(CatalogArrayAdapter):
    pass


class CatalogTableAdapter(CatalogNodeAdapter):
    def make_ws_schema(self):
        return {
            "type": "table-schema",
            "version": 1,
            "arrow_schema": self.structure().arrow_schema,
        }

    async def _stream(self, media_type, entry, body, partition, append):
        sequence = await self.context.streaming_cache.incr_seq(self.node.id)
        metadata = {
            "type": "table-data",
            "sequence": sequence,
            "timestamp": datetime.now().isoformat(),
            "mimetype": media_type,
            "partition": partition,
            "append": append,
        }

        await self.context.streaming_cache.set(
            self.node.id, sequence, metadata, payload=body
        )

    async def get(self, *args, **kwargs):
        return (await self.get_adapter()).get(*args, **kwargs)

    async def read(self, *args, **kwargs):
        return await ensure_awaitable((await self.get_adapter()).read, *args, **kwargs)

    async def write(self, media_type, deserializer, entry, body):
        self._require_managed_data()
        if self.context.streaming_cache:
            await self._stream(media_type, entry, body, None, False)
        data = await ensure_awaitable(deserializer, body)
        return await ensure_awaitable((await self.get_adapter()).write, data)

    async def read_partition(self, *args, **kwargs):
        return await ensure_awaitable(
            (await self.get_adapter()).read_partition, *args, **kwargs
        )

    async def write_partition(self, media_type, deserializer, entry, body, partition):
        self._require_managed_data()
        if self.context.streaming_cache:
            await self._stream(media_type, entry, body, partition, False)
        data = await ensure_awaitable(deserializer, body)
        return await ensure_awaitable(
            (await self.get_adapter()).write_partition, partition, data
        )

    async def append_partition(self, media_type, deserializer, entry, body, partition):
        self._require_managed_data()
        adapter = await self.get_adapter()
        if not hasattr(adapter, "append_partition"):
            raise HTTPException(
                status_code=HTTP_405_METHOD_NOT_ALLOWED,
                detail=(
                    "The storage of this table does not support appending to a "
                    "partition."
                ),
            )
        if self.context.streaming_cache:
            await self._stream(media_type, entry, body, partition, True)
        data = await ensure_awaitable(deserializer, body)
        return await ensure_awaitable(adapter.append_partition, partition, data)


def delete_physical_asset(
    data_uri, is_directory=False, table_name=None, dataset_id=None
):
    url = urlparse(data_uri)
    if url.scheme == "file":
        path = path_from_uri(data_uri)
        if is_directory:
            shutil.rmtree(path)
        else:
            Path(path).unlink()
    elif url.scheme in SQL_STORAGE_SCHEMES:
        if (table_name is not None) and (dataset_id is not None):
            storage = cast(SQLStorage, get_storage(data_uri))
            with closing(storage.connect()) as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        f'DELETE FROM "{table_name}" WHERE _dataset_id = {dataset_id:d};',
                    )
                conn.commit()

                # If the table is empty, we can drop it
                with conn.cursor() as cursor:
                    cursor.execute(f'SELECT COUNT(*) FROM "{table_name}";')
                    if cursor.fetchone()[0] == 0:
                        cursor.execute(f'DROP TABLE IF EXISTS "{table_name}";')
                conn.commit()

    elif url.scheme in SUPPORTED_OBJECT_URI_SCHEMES:
        storage = cast(ObjectStorage, get_storage(data_uri))
        store = storage.get_obstore_location()

        if prefix := data_uri.split(f"{storage.bucket}/", 1)[1]:
            for batch in store.list(prefix=prefix):
                store.delete([obj["path"] for obj in batch])
        else:
            raise ValueError(f"Cannot delete the entire bucket: {storage.bucket!r}")

    else:
        raise NotImplementedError(
            f"Cannot delete asset at {data_uri!r} because the scheme {url.scheme!r} is not supported."
        )


_STANDARD_SORT_KEYS = {
    "id": "key",
    # Maybe add things like structure_family here, but it's not clear what the
    # sort order would be.
}


def construct_order_by_clauses(sorting):
    clauses = []
    default_sorting_direction = 1
    for key, direction in sorting:
        if key == "":
            default_sorting_direction = direction
            continue
        if key in _STANDARD_SORT_KEYS:
            clause = getattr(orm.Node, _STANDARD_SORT_KEYS[key])
        else:
            # This can be given bare like "color" or namedspaced like
            # "metadata.color" to avoid the possibility of a name collision
            # with the standard sort keys.
            if key.startswith("metadata."):
                key = key[len("metadata.") :]
            clause = orm.Node.metadata_
            for segment in key.split("."):
                clause = clause[segment]
        if direction == -1:
            clause = clause.desc()
        clauses.append(clause)

    # Ensure deterministic ordering by id, which is strictly monotonic
    # (auto-increment) and therefore a sufficient tiebreaker on its own.
    # time_created is intentionally omitted: id already encodes insertion
    # order, and including time_created would require a two-column cursor
    # (time_created, id) for correct keyset pagination.
    clause = orm.Node.id
    if default_sorting_direction == -1:
        clause = clause.desc()
    clauses.append(clause)

    return clauses, default_sorting_direction


def slice_by_offset(items, offset=0, limit=None):
    """Slice an iterable by offset and limit

    Return the items and the next offset if there are more items.
    """

    stop = None if limit is None else offset + limit + 1
    items = list(it.islice(items, offset, stop))

    next_offset = None
    if (limit is not None) and (len(items) > limit):
        items.pop()  # Remove the extra item used to check for next page
        next_offset = offset + limit

    return items, next_offset


_TYPE_CONVERSION_MAP = {
    int: "as_integer",
    float: "as_float",
    str: "as_string",
    bool: "as_boolean",
}


def _get_value(value, type):
    # This is used only for SQLite, to get the types right
    # so that that index is used. There is probably a
    # cleaner way to handle this.
    # Study https://gist.github.com/brthor/e3d23ae549ee53cdea56d72d39ad1288
    # which may or may not be relevant anymore.
    return getattr(value, _TYPE_CONVERSION_MAP[type])()


def _sqlite_json_value(attr):
    """The JSON value at a path, as SQLite's JSON_EXTRACT returns it.

    JSON_EXTRACT returns SQL values of the JSON value's own type, so comparing
    them with a query value matches on type as well (0 does not equal '0').
    The as_*() accessors cannot be used for this: from SQLAlchemy 2.1 they
    render CAST(JSON_EXTRACT(...) AS <type>) on SQLite, which converts the
    stored value to the query value's type before comparing.
    """
    return func.json_extract(attr.left, attr.right)


def _prepare_structure(structure_family, structure):
    "Convert from pydantic model to dict."
    if structure is None:
        return None
    if isinstance(structure, dict):
        return structure
    return dataclasses.asdict(structure)


def binary_op(query, tree, operation):
    dialect_name = tree.context.engine.url.get_dialect().name
    keys = query.key.split(".")
    attr = orm.Node.metadata_[keys]
    if dialect_name == "sqlite":
        if query.value is None and operation in (operator.eq, operator.ne):
            # JSON_EXTRACT gives SQL NULL both for a JSON null and for a missing
            # key; JSON_TYPE tells them apart ('null' vs SQL NULL).
            condition = operation(func.json_type(attr.left, attr.right), "null")
        else:
            condition = operation(_sqlite_json_value(attr), query.value)
    # specific case where GIN optomized index can be used to speed up POSTGRES equals queries
    elif (dialect_name == "postgresql") and (operation == operator.eq):
        condition = orm.Node.metadata_.op("@>")(
            type_coerce(
                key_array_to_json(keys, query.value),
                orm.Node.metadata_.type,
            )
        )
    else:
        condition = operation(attr, type_coerce(query.value, orm.Node.metadata_.type))
    return tree.new_variation(conditions=tree.conditions + [condition])


def like(query, tree):
    keys = query.key.split(".")
    attr = orm.Node.metadata_[keys]
    condition = _get_value(attr, str).like(query.pattern)
    return tree.new_variation(conditions=tree.conditions + [condition])


def comparison(query, tree):
    OPERATORS = {
        Operator.lt: operator.lt,
        Operator.le: operator.le,
        Operator.gt: operator.gt,
        Operator.ge: operator.ge,
    }
    return binary_op(query, tree, OPERATORS[query.operator])


def contains(query, tree):
    attr = orm.Node.metadata_[query.key.split(".")]
    condition = _get_value(attr, type(query.value)).contains(query.value)
    return tree.new_variation(conditions=tree.conditions + [condition])


def full_text(query, tree):
    dialect_name = tree.context.engine.url.get_dialect().name
    if dialect_name == "sqlite":
        # The FTS5 column is typed JSON; MATCH is a text operator.
        condition = type_coerce(orm.metadata_fts5.c.metadata, Text).match(query.text)
    elif dialect_name == "postgresql":
        tsvector = func.jsonb_to_tsvector(
            sql_cast("simple", REGCONFIG),
            orm.Node.metadata_,
            sql_cast(["string"], JSONB),
        )
        condition = tsvector.op("@@")(func.to_tsquery("simple", query.text))
    else:
        raise UnsupportedQueryType("full_text")
    return tree.new_variation(conditions=tree.conditions + [condition])


def specs(query, tree):
    dialect_name = tree.context.engine.url.get_dialect().name
    conditions = []
    attr = orm.Node.specs
    if dialect_name == "sqlite":
        # SQLite stores JSON as text. Look for the serialized spec in it, as
        # text: instr knows no wildcards and is case-sensitive.
        text_attr = type_coerce(attr, Text)

        def has_spec(name):
            serialized = json.dumps(name, separators=(",", ":"))
            return func.instr(text_attr, f'{{"name":{serialized},') > 0

        for name in query.include:
            conditions.append(has_spec(name))
        for name in query.exclude:
            conditions.append(not_(has_spec(name)))
    elif dialect_name == "postgresql":

        def contains(specs):
            return attr.op("@>", is_comparison=True)(specs_array_to_json(specs))

        if query.include:
            conditions.append(contains(query.include))
        if query.exclude:
            conditions.append(not_(contains(query.exclude)))
    else:
        raise UnsupportedQueryType("specs")
    return tree.new_variation(conditions=tree.conditions + conditions)


def _access_tags_predicate(query, node, parent, dialect_name):
    """Condition: `node` carries one of the query's tags, as a child of `parent`.

    `parent` is a literal id (`/search`: all candidates share one parent) or
    `node.parent` (deep search: candidates sit at any depth).
    """
    if not query.tags:
        # Results cannot possibly match an empty list,
        # so put a False condition in the list ensuring that
        # there are no rows returned.
        return false()
    if query.tag_ids is not None:
        # Fast path (used for server-side ACL filtering): the tag names have
        # already been resolved to their ``access_tags.id`` values in the
        # async layer (see ``resolve_access_tag_ids`` /
        # ``tiled.server.utils.filter_for_access``). Filtering on literal
        # ``tag_id`` values -- rather than joining ``access_tags`` by name --
        # lets PostgreSQL apply the (parent_id, tag_id) extended statistics
        # and estimate this correlated subquery correctly.
        if not query.tag_ids:
            # None of the requested tag names exist; match nothing.
            return false()
        # Deduplicate and sort so the parameter value is stable across
        # requests (helps prepared-statement / plan reuse).
        tag_ids = sorted(set(query.tag_ids))
        if dialect_name == "postgresql":
            # Pass all ids in a single array parameter: `tag_id = ANY(...)`.
            tag_match = orm.NodeAccessTagAssociation.tag_id == any_(
                literal(tag_ids, ARRAY(Integer))
            )
        else:
            # SQLite has no array type; use a plain IN list.
            tag_match = orm.NodeAccessTagAssociation.tag_id.in_(tag_ids)
        return (
            select(orm.NodeAccessTagAssociation.node_id)
            .where(orm.NodeAccessTagAssociation.node_id == node.id)
            .where(orm.NodeAccessTagAssociation.parent_id == parent)
            .where(tag_match)
            .exists()
        )
    # Nodes carrying at least one of the given access tags.
    # EXISTS is used (vs IN) as it is much more preformant in SQLite,
    # though performance in Postgres appears similar for both.
    return (
        select(orm.NodeAccessTagAssociation.node_id)
        .join(orm.AccessTag, orm.AccessTag.id == orm.NodeAccessTagAssociation.tag_id)
        .where(orm.NodeAccessTagAssociation.node_id == node.id)
        .where(orm.NodeAccessTagAssociation.parent_id == parent)
        .where(orm.AccessTag.name.in_(query.tags))
        .exists()
    )


def access_tags_filter(query, tree):
    condition = _access_tags_predicate(
        query, orm.Node, tree.node.id, tree.context.engine.dialect.name
    )
    return tree.new_variation(
        access_filters=tree.access_filters + [(query, condition)],
    )


def in_or_not_in_sqlite(query, tree, method):
    keys = query.key.split(".")
    attr = orm.Node.metadata_[keys]
    if len(query.value) == 0:
        if method == "in_":
            # Results cannot possibly be "in" in an empty list,
            # so put a False condition in the list ensuring that
            # there are no rows return.
            condition = false()
        else:  # method == "not_in"
            # All results are always "not in" an empty list.
            condition = true()
    elif None in query.value:
        # SQL NULL never compares equal in IN / NOT IN, and JSON_EXTRACT gives
        # it both for a JSON null and for a missing key, so match a JSON null
        # with JSON_TYPE as Eq/NotEq do.
        values = [value for value in query.value if value is not None]
        json_type = func.json_type(attr.left, attr.right)
        if method == "in_":
            condition = json_type == "null"
            if values:
                condition = or_(condition, _sqlite_json_value(attr).in_(values))
        else:  # method == "not_in"
            # A missing key is excluded, as in a NotIn without None.
            condition = json_type != "null"
            if values:
                condition = and_(condition, _sqlite_json_value(attr).not_in(values))
    else:
        condition = getattr(_sqlite_json_value(attr), method)(query.value)
    return tree.new_variation(conditions=tree.conditions + [condition])


def in_or_not_in_postgresql(query, tree, method):
    keys = query.key.split(".")
    # Engage btree_gin index with @> operator
    if method == "in_":
        if len(query.value) == 0:
            condition = false()
        else:
            condition = or_(
                *(
                    orm.Node.metadata_.op("@>")(key_array_to_json(keys, item))
                    for item in query.value
                )
            )
    elif method == "not_in":
        if len(query.value) == 0:
            condition = true()
        else:
            condition = not_(
                or_(
                    *(
                        orm.Node.metadata_.op("@>")(key_array_to_json(keys, item))
                        for item in query.value
                    )
                )
            )
    return tree.new_variation(conditions=tree.conditions + [condition])


_IN_OR_NOT_IN_DIALECT_DISPATCH: dict[str, Callable] = {
    "sqlite": in_or_not_in_sqlite,
    "postgresql": in_or_not_in_postgresql,
}


def in_or_not_in(query, tree, method):
    METHODS = {"in_", "not_in"}
    if method not in METHODS:
        raise ValueError(f"method must be one of {METHODS}")
    dialect_name = tree.context.engine.url.get_dialect().name
    return _IN_OR_NOT_IN_DIALECT_DISPATCH[dialect_name](query, tree, method)


def key_present(query, tree):
    # Functionally in SQLAlchemy 'is not None' does not work as expected
    if tree.context.engine.url.get_dialect().name == "sqlite":
        condition = orm.Node.metadata_.op("->")("$." + query.key) != None  # noqa: E711
    else:
        keys = query.key.split(".")
        condition = (
            orm.Node.metadata_.op("#>")(sql_cast(keys, ARRAY(TEXT))) != None  # noqa: E711
        )
    condition = condition if getattr(query, "exists", True) else not_(condition)
    return tree.new_variation(conditions=tree.conditions + [condition])


def keys_filter(query, tree):
    condition = orm.Node.key.in_(query.keys)
    return tree.new_variation(conditions=tree.conditions + [condition])


def key_like(query, tree):
    # Case-sensitive on every backend. SQLAlchemy's startswith/endswith/contains
    # compile to LIKE, which SQLite evaluates case-insensitively, so SQLite gets
    # substr/instr instead. Neither form treats any character as a wildcard.
    dialect_name = tree.context.engine.url.get_dialect().name
    key = orm.Node.key
    if dialect_name == "sqlite":
        if query.before and query.after:
            condition = func.instr(key, query.key) > 0
        elif query.after:
            condition = func.substr(key, 1, len(query.key)) == query.key
        else:
            condition = func.substr(key, -len(query.key)) == query.key
    elif dialect_name == "postgresql":
        if query.before and query.after:
            condition = key.contains(query.key, autoescape=True)
        elif query.after:
            condition = key.startswith(query.key, autoescape=True)
        else:
            condition = key.endswith(query.key, autoescape=True)
    else:
        raise UnsupportedQueryType("key_like")
    return tree.new_variation(conditions=tree.conditions + [condition])


def structure_family(query, tree):
    condition = orm.Node.structure_family == query.value
    return tree.new_variation(conditions=tree.conditions + [condition])


CatalogNodeAdapter.register_query(Eq, partial(binary_op, operation=operator.eq))
CatalogNodeAdapter.register_query(NotEq, partial(binary_op, operation=operator.ne))
CatalogNodeAdapter.register_query(Comparison, comparison)
CatalogNodeAdapter.register_query(Contains, contains)
CatalogNodeAdapter.register_query(In, partial(in_or_not_in, method="in_"))
CatalogNodeAdapter.register_query(NotIn, partial(in_or_not_in, method="not_in"))
CatalogNodeAdapter.register_query(KeyPresent, key_present)
CatalogNodeAdapter.register_query(KeysFilter, keys_filter)
CatalogNodeAdapter.register_query(KeyLike, key_like)
CatalogNodeAdapter.register_query(StructureFamilyQuery, structure_family)
CatalogNodeAdapter.register_query(SpecsQuery, specs)
CatalogNodeAdapter.register_query(AccessTagsFilter, access_tags_filter)
CatalogNodeAdapter.register_query(FullText, full_text)
CatalogNodeAdapter.register_query(Like, like)


def in_memory(
    *,
    named_memory=None,
    metadata=None,
    specs=None,
    writable_storage=None,
    readable_storage=None,
    adapters_by_mimetype=None,
    top_level_access_tags=None,
    cache_config=None,
    webhook_secret_keys: list[str] | None = None,
):
    if not named_memory:
        uri = "sqlite:///:memory:"
    else:
        uri = f"sqlite:///file:{named_memory}?mode=memory&cache=shared&uri=true"
    # NOTE: catalog_pool_size and catalog_max_overflow are ignored when using an
    # in-memory catalog.
    return from_uri(
        uri=uri,
        metadata=metadata,
        specs=specs,
        writable_storage=writable_storage,
        readable_storage=readable_storage,
        init_if_not_exists=True,
        adapters_by_mimetype=adapters_by_mimetype,
        top_level_access_tags=top_level_access_tags,
        cache_config=cache_config,
        webhook_secret_keys=webhook_secret_keys,
    )


async def _create_mount_node_segments(engine, mount_path, specs=None, access_tags=None):
    """Create missing intermediate container nodes for a mount path.

    Walks the path segments, creating any that don't exist yet.
    DB triggers automatically maintain the nodes_closure table.
    The leaf node (last segment) receives the given specs and access_tags;
    intermediate nodes get empty defaults.
    """
    from sqlalchemy import insert

    specs = specs or []
    access_tags = normalize_access_tags(access_tags or [])
    async with engine.begin() as conn:
        parent_id = 0  # root node id
        for i, segment in enumerate(mount_path):
            is_leaf = i == len(mount_path) - 1
            # Check if this segment exists under parent_id
            statement = (
                select(orm.Node.id)
                .where(orm.Node.parent == parent_id)
                .where(orm.Node.key == segment)
            )
            node_id = (await conn.execute(statement)).scalar()
            if node_id is None:
                # Create the container node
                result = await conn.execute(
                    insert(orm.Node).values(
                        key=segment,
                        parent=parent_id,
                        structure_family=StructureFamily.container,
                        metadata_={},
                        specs=specs if is_leaf else [],
                    )
                )
                node_id = result.inserted_primary_key[0]
                node_access_tags_association = (
                    access_tags if is_leaf else normalize_access_tags([])
                )
                if node_access_tags_association:
                    # Resolve tag names to ids; raise on any undefined tag.
                    rows = (
                        await conn.execute(
                            select(orm.AccessTag.id, orm.AccessTag.name).where(
                                orm.AccessTag.name.in_(node_access_tags_association)
                            )
                        )
                    ).all()
                    missing = set(node_access_tags_association) - {
                        name for _, name in rows
                    }
                    if missing:
                        raise ValueError(
                            "Cannot apply access tags that are not defined: "
                            f"{sorted(missing)}"
                        )
                    await conn.execute(
                        insert(orm.NodeAccessTagAssociation).values(
                            [
                                {"node_id": node_id, "tag_id": tag_id}
                                for tag_id, _ in rows
                            ]
                        )
                    )
                logger.info(
                    "Created container node %r (id=%d) under parent_id=%d.",
                    segment,
                    node_id,
                    parent_id,
                )
            parent_id = node_id


def from_uri(
    uri,
    *,
    metadata=None,
    specs=None,
    writable_storage=None,
    readable_storage=None,
    init_if_not_exists=False,
    adapters_by_mimetype=None,
    top_level_access_tags=None,
    mount_node: str | list[str] | None = None,
    create_mount_nodes_if_not_exist=False,
    cache_config=None,
    webhook_secret_keys: list[str] | None = None,
    catalog_pool_size=5,
    storage_pool_size=5,
    catalog_max_overflow=10,
    storage_max_overflow=10,
):
    uri = ensure_specified_sql_driver(uri)
    if init_if_not_exists and not is_memory_sqlite(uri):
        # An in-memory SQLite database is transient and private to the connection
        # pool that `startup()` opens, so it is initialized there (without alembic).
        # Only a persistent database needs to be created and stamped here.
        if initialize_catalog_database(uri):
            redacted_url = make_url(uri)._replace(password="[redacted]")
            logger.info(f"Initialized new catalog database at {redacted_url}.")

    database_settings = DatabaseSettings(
        uri=uri,
        pool_size=catalog_pool_size,
        max_overflow=catalog_max_overflow,
        pool_pre_ping=False,
    )
    context = Context(
        database_settings,
        writable_storage,
        readable_storage,
        adapters_by_mimetype,
        cache_config,
        storage_pool_size=storage_pool_size,
        storage_max_overflow=storage_max_overflow,
        webhook_secret_keys=webhook_secret_keys,
    )
    node = RootNode(metadata, specs, top_level_access_tags)
    mount_path = (
        [segment for segment in mount_node.split("/") if segment]
        if isinstance(mount_node, str)
        else mount_node
    )
    adapter = CatalogContainerAdapter(
        context,
        node,
        mount_path=mount_path,
        create_mount_nodes_if_not_exist=create_mount_nodes_if_not_exist,
    )

    return adapter


def format_distinct_result(results, counts):
    if counts:
        formatted_result = [
            {"value": value, "count": count} for value, count in results
        ]
    else:
        formatted_result = [{"value": value} for (value,) in results]
    return formatted_result


class WouldDeleteData(RuntimeError):
    pass


class Collision(Conflicts):
    pass


def key_array_to_json(keys, value):
    """Take JSON accessor information as an array of keys and value

    Parameters
    ----------
    keys : iterable
        An array of keys to be created in the object.
    value : string
        Value assigned to the final key.

    Returns
    -------
    json
        JSON object for use in postgresql queries.

    Examples
    --------
    >>> key_array_to_json(['x','y','z'], 1)
    {'x': {'y': {'z': 1}}
    """
    return {keys[0]: reduce(lambda x, y: {y: x}, keys[1:][::-1], value)}


def specs_array_to_json(specs):
    """Take array of Specs strings and convert them to a `penguin` @> friendly array
    Assume constructed array will feature keys called "name"

    Parameters
    ----------
    specs : iterable
        An array of specs strings to be searched for.

    Returns
    -------
    json
        JSON object for use in postgresql queries.

    Examples
    --------
    >>> specs_array_to_json(['foo','bar'])
    [{"name":"foo"},{"name":"bar"}]
    """
    return [{"name": spec} for spec in specs]


def node_from_segments(segments, root_id=0):
    """Create an SQLAlchemy select statement to find a node based on its path

    Queries the database recursively to find the node with the given ancestors
    and key.

    Parameters
    ----------
        segments : list of str
            The path segments leading to the node, e.g. ['A', 'x', 'i'].
        root_id : int
            The ID of the root node, typically 0 for the root of the catalog.

    Returns
    -------
        sqlalchemy.sql.selectable.Select
    """

    # Create an alias for each ancestor node in the path and build the join chain
    orm_NodeAliases = [aliased(orm.Node) for _ in range(len(segments))] + [orm.Node]
    statement = select(orm_NodeAliases[-1])  # Select the child node
    statement = statement.select_from(orm_NodeAliases[0])  # Start from the ancestor
    statement = statement.where(orm_NodeAliases[0].id == root_id)
    for i, segment in enumerate(segments):
        parent, child = orm_NodeAliases[i], orm_NodeAliases[i + 1]
        statement = statement.join(child, child.parent == parent.id).where(
            child.key == segment
        )

    return statement


STRUCTURES = {
    StructureFamily.array: CatalogArrayAdapter,
    StructureFamily.awkward: CatalogAwkwardAdapter,
    StructureFamily.bytes: CatalogBytesAdapter,
    StructureFamily.container: CatalogContainerAdapter,
    StructureFamily.ragged: CatalogRaggedAdapter,
    StructureFamily.sparse: CatalogSparseAdapter,
    StructureFamily.table: CatalogTableAdapter,
}
