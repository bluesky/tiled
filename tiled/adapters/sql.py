from __future__ import annotations

import copy
import hashlib
import logging
import os
import re
from collections.abc import Callable, Iterator, Sequence, Set
from contextlib import AbstractContextManager, closing, nullcontext
from typing import (
    TYPE_CHECKING,
    Any,
    Literal,
    TypedDict,
    cast,
)
from urllib.parse import urlparse

from tiled.utils import UnsafeIdentifier

if TYPE_CHECKING:
    from .awkward import AwkwardAdapter
    from .ragged import RaggedAdapter

import adbc_driver_manager
import numpy
import pandas
import pyarrow
from sqlalchemy.sql.compiler import RESERVED_WORDS

from tiled.adapters.core import Adapter

from ..catalog.orm import Node
from ..storage import (
    EmbeddedSQLStorage,
    RemoteSQLStorage,
    SQLStorage,
    Storage,
    get_storage,
    strip_connection_parameters,
    strip_storage_uri_query_on_write,
)
from ..structures.core import Spec, StructureFamily
from ..structures.data_source import Asset, DataSource
from ..structures.table import TableStructure
from ..type_aliases import JSON
from .array import ArrayAdapter
from .utils import ColumnMismatchError

try:
    from opentelemetry import trace as _otel_trace

    _STORAGE_TRACER = _otel_trace.get_tracer("tiled.storage")
except ImportError:  # OpenTelemetry is an optional dependency.
    _STORAGE_TRACER = None

DIALECTS = Literal["postgresql", "sqlite", "duckdb"]
TABLE_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")
# What a table name read back from a catalog must look like.
STORED_TABLE_NAME_PATTERN = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
COLUMN_NAME_PATTERN = re.compile(r"^[a-zA-Z_].*$")
FORBIDDEN_CHARACTERS = re.compile(
    r"""
    (
      '           # single quote -- ends string literals
    | "           # double quote -- ends quoted identifiers (PostgreSQL)
    | `           # backtick -- ends quoted identifiers (MySQL)
    | ;           # semicolon -- terminates statements (SQL injection risk)
    | --          # double dash -- starts comments (SQL injection risk)
    | /\*         # \* -- starts block comment
    | \*/         # */ -- ends block comment
    | \\          # backslash -- escape character (esp. in MySQL)
    | %           # percent -- wildcards (in LIKE patterns, can be tricky if misused)
    | \(          # parenthesis -- alters grouping, can break expressions
    | \)          #
    | =           # equals -- can change logic (injections in expressions)
    | \+          # plus -- can change logic (injections in expressions)
    )
    """,
    re.VERBOSE,
)
# NOTE: While capital letters are allowed in SQL identifiers, we convert column names
# to lower case to avoid potential collisions (in SQLite). The original name with
# upper case letters is retained in the structure, but attempts to create columns
# e.g. "A" and "a" will raise an error.
# Furthermore, user-specified table names can only be in lower case.

logger = logging.getLogger(__name__)


class _OrderByArgs(TypedDict):
    column: str
    direction: Literal["asc", "desc"]


def _is_orderable_type(arrow_type: pyarrow.DataType) -> bool:
    """Return True if the Arrow type can be used in a SQL ORDER BY clause.

    Nested types (list, struct, map) cannot be sorted in SQL.
    """
    return not (
        pyarrow.types.is_list(arrow_type)
        or pyarrow.types.is_large_list(arrow_type)
        or pyarrow.types.is_fixed_size_list(arrow_type)
        or pyarrow.types.is_struct(arrow_type)
        or pyarrow.types.is_map(arrow_type)
    )


def _is_primary_key_type(arrow_type: pyarrow.DataType) -> bool:
    """Return True if the Arrow type is suitable for use as a primary key column.

    In addition to the non-orderable nested types, floating-point columns are
    rejected: NaN != NaN semantics and precision issues make float primary keys
    almost always a mistake.
    """
    return _is_orderable_type(arrow_type) and not pyarrow.types.is_floating(arrow_type)


def is_unique_violation(exc: adbc_driver_manager.Error) -> bool:
    """Return True if ``exc`` is a SQL unique/PK constraint violation.

    The ADBC postgres driver reports unique-violations as ``ProgrammingError``
    rather than ``IntegrityError`` (the spec-mandated subclass). Both expose a
    ``sqlstate`` attribute; per SQL:2008 all integrity-constraint violations
    use SQLSTATE class ``23``. Fall back to ``isinstance(IntegrityError)`` when
    SQLSTATE is unavailable (e.g. other drivers).
    """
    sqlstate = getattr(exc, "sqlstate", None) or ""
    if sqlstate.startswith("23"):
        return True
    return isinstance(exc, adbc_driver_manager.IntegrityError)


def index_name(table_name: str, unique: bool = False) -> str:
    """The name of the index of a table on its datasets and partitions, or of its unique
    index on the primary key within a dataset.

    The names of indexes are unique in a database, not in a table, so each table needs
    its own. A digest of the table name keeps them within the 63 bytes of an identifier.
    """
    prefix = "unique_ordering_per_dataset" if unique else "dataset_and_partition"
    digest = hashlib.md5(table_name.encode()).hexdigest()[:16]
    return f"{prefix}_index_{digest}"


def create_index_statements(
    table_name: str, primary_key: list[str] | None = None, concurrently: bool = False
) -> dict[str, str]:
    """Map the name of each index that a table should have to the statement creating it.

    Every table is indexed on its datasets and partitions, to speed up queries. A table
    with a primary key also has a unique index on the primary key within a dataset.
    PostgreSQL can build an index concurrently, without blocking writes to the table.
    """
    how = "CONCURRENTLY " if concurrently else ""
    name = index_name(table_name)
    statements = {
        name: f"CREATE INDEX {how}IF NOT EXISTS {name} "
        f'ON "{table_name}"(_dataset_id, _partition_id)'
    }
    if primary_key:
        name = index_name(table_name, unique=True)
        pkey_columns = ", ".join([f'"{col.lower()}"' for col in primary_key])
        statements[name] = (
            f"CREATE UNIQUE INDEX {how}IF NOT EXISTS {name} "
            f'ON "{table_name}"(_dataset_id, {pkey_columns})'
        )
    return statements


def tables_and_indexes(
    conn: adbc_driver_manager.dbapi.Connection, dialect: str
) -> tuple[set[str], set[str]]:
    "The names of the tables that hold datasets, and of the usable indexes, in a database."
    if dialect == "sqlite":
        tables_query = (
            "SELECT m.name FROM sqlite_master m JOIN pragma_table_info(m.name) c "
            "WHERE m.type = 'table' AND c.name = '_dataset_id'"
        )
        indexes_query = "SELECT name FROM sqlite_master WHERE type = 'index'"
    else:
        tables_query = (
            "SELECT table_name FROM information_schema.columns "
            "WHERE column_name = '_dataset_id' AND table_schema = current_schema()"
        )
        if dialect == "duckdb":
            indexes_query = "SELECT index_name FROM duckdb_indexes()"
        else:
            # A concurrent build that failed leaves an invalid index behind.
            indexes_query = (
                "SELECT c.relname FROM pg_index i "
                "JOIN pg_class c ON c.oid = i.indexrelid WHERE i.indisvalid"
            )
    names = []
    for query in (tables_query, indexes_query):
        with conn.cursor() as cursor:
            cursor.execute(query)
            names.append({name for (name,) in cursor.fetchall()})
    return names[0], names[1]


def tables_without_indexes(storage: SQLStorage) -> list[str]:
    "The names of the tables in a storage that lack the index on datasets and partitions."
    with closing(storage.connect()) as conn:
        tables, indexes = tables_and_indexes(conn, storage.dialect)
    return sorted(table for table in tables if index_name(table) not in indexes)


def create_missing_indexes(
    storage: SQLStorage, primary_keys: dict[str, list[str] | None]
) -> Iterator[tuple[str, str, bool]]:
    """Create the indexes that the tables in a storage lack.

    A table is indexed when it is created. This is for tables that were created by
    Tiled 0.2.25 or older, where one table in the database got each index and the
    others got none. Those two indexes are dropped at the end.

    Parameters
    ----------
    storage : SQLStorage
    primary_keys : the primary key, if any, of each table, by table name. Tables that
        are not in the storage are skipped.

    Yields
    ------
    The name of a table, the name of an index it lacked, and whether the index was
    created. A unique index cannot be created on a table that holds duplicates.
    """
    concurrently = storage.dialect == "postgresql"
    how = "CONCURRENTLY " if concurrently else ""
    with closing(storage.connect()) as conn:

        def execute(statement: str) -> None:
            with conn.cursor() as cursor:
                cursor.execute(statement)

        tables, indexes = tables_and_indexes(conn, storage.dialect)
        conn.commit()
        # Building an index concurrently cannot run in a transaction.
        conn.adbc_connection.set_autocommit(True)
        try:
            for table_name in sorted(tables & primary_keys.keys()):
                statements = create_index_statements(
                    table_name, primary_keys[table_name], concurrently
                )
                for name, statement in statements.items():
                    if name in indexes:
                        continue
                    execute(f"DROP INDEX {how}IF EXISTS {name}")  # if invalid
                    try:
                        execute(statement)
                    except adbc_driver_manager.Error as exc:
                        # DuckDB does not set an SQLSTATE.
                        if not (
                            is_unique_violation(exc) or "Constraint Error" in str(exc)
                        ):
                            raise
                        execute(f"DROP INDEX {how}IF EXISTS {name}")
                        yield table_name, name, False
                    else:
                        yield table_name, name, True
            for name in (
                "dataset_and_partition_index",
                "unique_ordering_per_dataset_index",
            ):
                execute(f"DROP INDEX {how}IF EXISTS {name}")
        finally:
            conn.adbc_connection.set_autocommit(False)


class SQLAdapter(Adapter[TableStructure]):
    """SQLAdapter Class

    This class provides an interface for interacting with SQL databases.

    Parameters
    ----------
    data_uri : the uri of the database, starting either with "duckdb://" or "postgresql://"
    structure : the structure of the data; structure is not optional for sql database
    table_name : the name of the table in the database. Will be converted to lower case in
        all SQL queries.
    dataset_id : the dataset id of the data in the storage database.
    metadata : the optional metadata of the data.
    specs : the specs.
    """

    structure_family: StructureFamily = StructureFamily.table

    def __init__(
        self,
        data_uri: str,
        structure: TableStructure,
        table_name: str,
        dataset_id: int,
        *,
        order_by_args: list[_OrderByArgs] | None = None,
        primary_key: list[str] | None = None,
        metadata: JSON | None = None,
        specs: list[Spec] | None = None,
    ) -> None:
        self.storage: SQLStorage = cast(SQLStorage, get_storage(data_uri))
        self._metadata = metadata or {}
        self._structure = structure
        self.specs = list(specs or [])
        # Both go into SQL statements as text. The server chooses them for the
        # data sources it creates, but a catalog may hold other values. A
        # stored table name may have capitals, so only the characters that a
        # quoted identifier cannot hold safely are refused.
        is_safe_identifier(table_name, STORED_TABLE_NAME_PATTERN)
        if not isinstance(dataset_id, int) or isinstance(dataset_id, bool):
            raise UnsafeIdentifier(f"The dataset id {dataset_id!r} is not an integer.")
        self.table_name = table_name
        self.dataset_id = dataset_id

        self.order_by_args: list[_OrderByArgs] = order_by_args or []
        self.primary_key: list[str] = primary_key or []

        for arg in self.order_by_args:
            column = arg["column"]
            direction = arg["direction"]
            if column not in self.structure().columns:
                raise ValueError(
                    f"order_by column '{column}' is not in the structure columns"
                )
            if direction not in ("asc", "desc"):
                raise ValueError(
                    f"order_by direction must be 'asc' or 'desc', got '{direction}'"
                )
            arrow_type = self.structure().arrow_schema_decoded.field(column).type
            if not _is_orderable_type(arrow_type):
                raise ValueError(
                    f"order_by column '{column}' has type {arrow_type} which cannot be sorted in SQL"
                )
        for key in self.primary_key:
            if key not in self.structure().columns:
                raise ValueError(
                    f"primary_key column '{key}' is not in the structure columns"
                )
            arrow_type = self.structure().arrow_schema_decoded.field(key).type
            if not _is_primary_key_type(arrow_type):
                raise ValueError(
                    f"primary_key column '{key}' has type {arrow_type} which is not suitable "
                    f"as a primary key (nested types and floating-point types are not allowed)"
                )

        super().__init__(structure, metadata=metadata, specs=specs)

    @classmethod
    def supported_storage(cls) -> Set[type[Storage]]:
        return {SQLStorage, EmbeddedSQLStorage, RemoteSQLStorage}

    @classmethod
    def get_table_name(cls, data_source: DataSource[TableStructure]) -> str:
        "If not defined, generate a default table name based on the Arrow schema and parameters"

        suffix = "".join(data_source.parameters.get("primary_key", ""))
        encoded = (data_source.structure.arrow_schema + suffix).encode()
        default = "table_" + hashlib.md5(encoded).hexdigest().lower()
        table_name: str = data_source.parameters.setdefault("table_name", default)
        is_safe_identifier(table_name, TABLE_NAME_PATTERN, allow_reserved_words=False)

        return table_name

    @classmethod
    def init_storage(
        cls,
        storage: SQLStorage,
        data_source: DataSource[TableStructure],
        path_parts: list[str] | None = None,
    ) -> DataSource[TableStructure]:
        """Initialize (or update) a data source, including the list of assets, for given uri.

        Parameters
        ----------
        storage: SQLStorage
        data_source : DataSource
        path_parts : List[str]
            Not used by this adapter

        Returns
        -------
        A modified copy of the data source
        """
        data_source = copy.deepcopy(data_source)  # Do not mutate caller input.

        # Prefix columns with internal _dataset_id, _partition_id, ...
        schema = data_source.structure.arrow_schema_decoded
        schema = schema.insert(0, pyarrow.field("_partition_id", pyarrow.int16()))
        schema = schema.insert(0, pyarrow.field("_dataset_id", pyarrow.int32()))
        table_name = cls.get_table_name(data_source)
        create_table_statement = arrow_schema_to_create_table(
            schema, table_name, cast(DIALECTS, storage.dialect)
        )

        # If there is a primary_key parameter, first validate it against the table schema
        if primary_key := data_source.parameters.get("primary_key"):
            for key in primary_key:
                if key not in data_source.structure.columns:
                    raise ValueError(
                        f"primary_key column '{key}' is not in the structure columns"
                    )
                arrow_type = data_source.structure.arrow_schema_decoded.field(key).type
                if not _is_primary_key_type(arrow_type):
                    raise ValueError(
                        f"primary_key column '{key}' has type {arrow_type} which is not suitable "
                        f"as a primary key (nested types and floating-point types are not allowed)"
                    )

        with closing(storage.connect()) as conn:
            with conn.cursor() as cursor:
                cursor.execute(create_table_statement)

            # Index the table, unless it holds rows already: building an index on a
            # large table takes long, and blocks writes to it meanwhile.
            with conn.cursor() as cursor:
                cursor.execute(f'SELECT 1 FROM "{table_name}" LIMIT 1')
                is_empty = cursor.fetchone() is None
            if is_empty:
                for statement in create_index_statements(
                    table_name, primary_key
                ).values():
                    with conn.cursor() as cursor:
                        cursor.execute(statement)

            # Just once, create a SEQUENCE (or the closest analogue in SQLite) to
            # provide unique dataset_id for each dataset in this database.
            # (If it exists, do nothing.)
            # Then obtain the next value in the SEQUENCE for the dataset we are
            # initializing here.
            if storage.dialect == "sqlite":
                # Create single-row table with a counter, if it does not exist.
                with conn.cursor() as cursor:
                    cursor.execute(
                        "CREATE TABLE IF NOT EXISTS _dataset_id_counter (value INTEGER NOT NULL)"
                    )
                with conn.cursor() as cursor:
                    cursor.execute(
                        "INSERT INTO _dataset_id_counter (value) "
                        "SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM _dataset_id_counter)"
                    )
                with conn.cursor() as cursor:
                    # Increment the counter.
                    cursor.execute(
                        "UPDATE _dataset_id_counter SET value = value + 1 "
                        "RETURNING value"
                    )
                    (dataset_id,) = cursor.fetchone()
            else:
                with conn.cursor() as cursor:
                    cursor.execute("CREATE SEQUENCE IF NOT EXISTS _dataset_id_counter")
                with conn.cursor() as cursor:
                    cursor.execute("SELECT nextval('_dataset_id_counter')")
                    (dataset_id,) = cursor.fetchone()
            data_source.parameters["dataset_id"] = dataset_id
            conn.commit()

        # Store URI *without* credentials. Behind a feature flag, also strip
        # connection-tuning query parameters. (Reads match on database name
        # regardless, via get_storage, so Assets written either way remain
        # resolvable.)
        data_uri = (
            strip_connection_parameters(storage.uri)
            if strip_storage_uri_query_on_write()
            else storage.uri
        )
        data_source.assets.append(
            Asset(
                data_uri=data_uri,
                is_directory=False,
                parameter="data_uri",
                num=None,
            )
        )
        return data_source

    @classmethod
    def from_catalog(
        cls,
        data_source: DataSource[TableStructure],
        node: Node,
        /,
        **kwargs: Any | None,
    ) -> SQLAdapter:
        return cls(
            data_source.assets[0].data_uri,
            structure=data_source.structure,
            table_name=data_source.parameters["table_name"],
            dataset_id=data_source.parameters["dataset_id"],
            order_by_args=data_source.parameters.get("order_by_args"),
            primary_key=data_source.parameters.get("primary_key"),
            metadata=node.metadata_,
            specs=node.specs,
        )

    def structure(self) -> TableStructure:
        return self._structure

    def get(self, key: str) -> ArrayAdapter | AwkwardAdapter | RaggedAdapter | None:
        """Get the data for a specific key

        Parameters
        ----------
        key : a string to indicate which column to be retrieved

        Returns
        -------
        The column for the associated key.
        """
        if key not in self.structure().columns:
            return None
        return self[key]

    def __getitem__(
        self, key: str
    ) -> ArrayAdapter | AwkwardAdapter | RaggedAdapter | None:
        """Get the data for a specific key.

        Parameters
        ----------
        key : a string to indicate which column to be retrieved

        Returns
        -------
        The column for the associated key.
        """

        # Must compute to determine shape.
        array = self.read([key])[key].infer_objects().to_numpy()
        if array.dtype.name != "object":
            return ArrayAdapter.from_array(array)

        if (
            array.dtype.name == "object"
            and len(array)
            and isinstance(array[0], numpy.ndarray)
        ):
            # accumulate errors until an attempt succeeds
            errors: list[Exception] = []

            try:
                array = numpy.vstack(cast("Sequence[numpy.ndarray]", array))
                return ArrayAdapter.from_array(array)
            except ValueError as err:
                errors.append(err)

            try:
                from .ragged import RaggedAdapter

                return RaggedAdapter.from_array(array)
            except Exception as err:
                errors.append(err)

            # Defensive fallback. In practice this branch is unreachable via
            # real SQL data: arrow list columns are uniformly typed, and
            # ``ragged.array`` accepts every numeric or string-like jagged
            # input that survives arrow round-trip (it even reinterprets
            # bytes/strings as ``uint8`` rather than rejecting them). This
            # path exists to handle hypothetical awkward forms (records,
            # unions, etc.) that ragged cannot represent but that some
            # future storage backend might surface. Not covered by tests
            # because no real fixture can reach it.
            try:
                from .awkward import AwkwardAdapter

                return AwkwardAdapter.from_array(array)
            except Exception as err:
                errors.append(err)

            # Also defensive: ``AwkwardAdapter.from_array`` accepts essentially
            # any ndarray content (including structured dtypes, void, object
            # cells with dicts/None). For this branch to fire, all three of
            # vstack / ragged / awkward must reject the input. No real SQL
            # round-trip can produce such data today; logging here is purely
            # to aid debugging if a future upstream change makes it reachable.
            logger.error(
                "No adapter found that accepts object-array at key %s. (%s)",
                key,
                errors,
            )

        # fallback to string representation conversion in ArrayAdapter
        return ArrayAdapter.from_array(array)

    def items(
        self,
    ) -> Iterator[tuple[str, ArrayAdapter | AwkwardAdapter | RaggedAdapter]]:
        """Iterate over the SQLAdapter data.

        Returns
        -------
        An iterator for the data in the associated database.
        """
        yield from (
            (key, adapter)
            for key in self._structure.columns
            if (adapter := self[key]) is not None
        )

    def append_partition(
        self,
        partition: int,
        data: list[pyarrow.RecordBatch]
        | pyarrow.RecordBatch
        | pandas.DataFrame
        | pyarrow.Table,
    ) -> None:
        """Write the data as arrow format

        Parameters
        ----------
        partition : int
            The partition number to which the data will be appended.
        data : list[pyarrow.RecordBatch] | pyarrow.RecordBatch | pandas.DataFrame | pyarrow.Table
            data to append to the database.
        """

        # Convert the data to pyarrow table
        if isinstance(data, pyarrow.Table):
            table = data
        elif isinstance(data, pandas.DataFrame):
            table = pyarrow.Table.from_pandas(data)
        else:
            if not isinstance(data, list):
                batches = [data]
            else:
                batches = data
            table = pyarrow.Table.from_batches(batches)
        # Put the columns in the order of the structure's schema, and cast.
        schema = self.structure().arrow_schema_decoded
        if set(table.column_names) != set(schema.names):
            raise ColumnMismatchError(
                f"The columns {table.column_names} do not match the columns of "
                f"this table, {schema.names}."
            )
        try:
            table = table.select(schema.names).cast(schema)
        except (pyarrow.ArrowInvalid, pyarrow.ArrowNotImplementedError) as err:
            # A value cannot be represented in the column's type (a float with
            # a fraction in an integer column, text that is not a number), or
            # there is no cast between the types at all (a list into a number).
            raise ColumnMismatchError(
                f"The data cannot be cast to the types of this table: {err}"
            ) from err
        # Prepend columns for internal dataset_id and partition number.
        dataset_id_column = self.dataset_id * numpy.ones(len(table), dtype=numpy.int32)
        partition_id_column = partition * numpy.ones(len(table), dtype=numpy.int16)
        table = table.add_column(
            0, pyarrow.field("_partition_id", pyarrow.int16()), [partition_id_column]
        )
        table = table.add_column(
            0, pyarrow.field("_dataset_id", pyarrow.int32()), [dataset_id_column]
        )
        # Convert column names to lower case
        if upr_lwr_case_mapping := {
            c: c.lower() for c in table.column_names if c != c.lower()
        }:
            table = table.rename_columns(upr_lwr_case_mapping)

        with closing(self.storage.connect()) as conn:
            with conn.cursor() as cursor:
                with self._adbc_ingest_span():
                    cursor.adbc_ingest(self.table_name, table, mode="append")
            conn.commit()

    def _adbc_ingest_span(self) -> AbstractContextManager[Any]:
        """OpenTelemetry tracing span for the bulk `adbc_ingest` write.

        `adbc_ingest` bypasses the DBAPI `execute()` path, so the generic
        dbapi instrumentation does not trace it; emit a span explicitly with the
        same db attributes as the other storage spans. A no-op if OpenTelemetry
        is not installed or tracing is not configured.
        """
        if _STORAGE_TRACER is None or not os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT"):
            return nullcontext()
        attributes = {
            "db.system": self.storage.dialect,
            "db.sql.table": self.table_name,
        }
        db_name = urlparse(self.storage.uri).path.lstrip("/")
        if db_name:
            attributes["db.name"] = db_name
        return cast(
            AbstractContextManager[Any],
            _STORAGE_TRACER.start_as_current_span(
                "adbc_ingest",
                kind=_otel_trace.SpanKind.CLIENT,
                attributes=attributes,
            ),
        )

    def _read_full_table_or_partition(
        self, fields: list[str] | None = None, partition: int | None = None
    ) -> pyarrow.Table:
        """Read the data from the database

        This is a helper function to read the data from the database. The result
        is a pyarrow table containing rows either from the entire table or from a
        specific partition. The retained columns are cast to the original type.

        Parameters
        ----------
        fields : optional string to return the data in the specified field.
        partition : optional int to return the data in the specified partition.

        Returns
        -------
        The concatenated table as pyarrow table.
        """

        # Make sure that requested columns exist and safe to put in SQL query.
        schema = self.structure().arrow_schema_decoded
        if fields:
            if unknown := [field for field in fields if field not in schema.names]:
                raise KeyError(f"Unknown columns: {unknown}")
            req_cols = list(fields)
        else:
            req_cols = schema.names

        query = (
            "SELECT " + ", ".join([f'"{c.lower()}"' for c in req_cols]) + " "
            f'FROM "{self.table_name}" '
            f"WHERE _dataset_id={self.dataset_id} "
        )

        if partition is not None:
            query += f"AND _partition_id={int(partition)}"
            order_by_partition = []
        else:
            order_by_partition = [{"column": "_partition_id", "direction": "asc"}]

        order_by = [
            f'"{c["column"].lower()}" {c["direction"].upper()}'
            for c in self.order_by_args + order_by_partition
        ]
        # SQL leaves the order of rows that tie on the keys above undefined.
        # rowid follows insertion order in DuckDB and SQLite.
        if self.storage.dialect in ("duckdb", "sqlite"):
            order_by.append("rowid")
        if order_by:
            query += " ORDER BY " + ", ".join(order_by)

        with closing(self.storage.connect()) as conn:
            with conn.cursor() as cursor:
                cursor.execute(query)
                data = cursor.fetch_arrow_table()
            conn.commit()

        # The database may have stored this in a coarser type, such as
        # storing uint8 data as int16. Cast it to the original type.
        # Additionally, back-convert lower case column names to their original names.
        if lwr_upr_case_mapping := {c.lower(): c for c in req_cols if c != c.lower()}:
            data = data.rename_columns(lwr_upr_case_mapping)
        target_schema = pyarrow.schema(
            [schema.field(schema.get_field_index(name)) for name in req_cols]
        )

        return data.cast(target_schema)

    def read(self, fields: list[str] | None = None) -> pandas.DataFrame:
        """Read the concatenated data from the entire table.

        Parameters
        ----------
        fields: optional string to return the data in the specified field.

        Returns
        -------
        The concatenated table as pandas dataframe.
        """

        return self._read_full_table_or_partition(fields=fields).to_pandas()

    def read_partition(
        self, partition: int, fields: list[str] | None = None
    ) -> pandas.DataFrame:
        """Read a batch of data from a given partition.

        Parameters
        ----------
        partition : int
        fields : Optional[List[str]]
            Optional list of field names to select. By default return all.

        Returns
        -------
        The concatenated table as pandas dataframe.
        """

        return self._read_full_table_or_partition(
            fields=fields, partition=partition
        ).to_pandas()


# Mapping between Arrow types and PostgreSQL column type name.
ARROW_TO_PG_TYPES: dict[pyarrow.Field, str] = {
    # Boolean
    pyarrow.bool_(): "BOOLEAN",
    # Integers
    pyarrow.int8(): "SMALLINT",  # no native int8, use int16
    pyarrow.int16(): "SMALLINT",
    pyarrow.int32(): "INTEGER",
    pyarrow.int64(): "BIGINT",
    # Since PG has not native unsigned int,
    # use signed int one size up.
    pyarrow.uint8(): "SMALLINT",
    pyarrow.uint16(): "INTEGER",
    pyarrow.uint32(): "BIGINT",
    # pyarrow.uint64() not supported
    # Floating Point
    # pyarrow.float16(): "REAL",
    pyarrow.float32(): "REAL",
    pyarrow.float64(): "DOUBLE PRECISION",
    # String Types
    pyarrow.string(): "TEXT",
    pyarrow.large_string(): "TEXT",
    # TODO Consider adding support for these types, with testing.
    # # Binary Types
    # pyarrow.binary(): "bytea",
    # pyarrow.large_binary(): "bytea",
    # # Date/Time Types
    # pyarrow.date32(): "date",
    # pyarrow.date64(): "date",
    # pyarrow.time32("s"): "time",
    # pyarrow.time64("us"): "time",
    # pyarrow.timestamp(
    #     "us"
    # ): "timestamp",  # Note: becomes timestamptz if timezone specified
    # # Duration/Interval
    # pyarrow.duration("us"): "interval",
    # # Decimal Types
    # pyarrow.decimal128(precision=38, scale=9): "numeric",
    # pyarrow.decimal256(precision=76, scale=18): "numeric",
}


def arrow_field_to_pg_type(field: pyarrow.Field | pyarrow.DataType) -> str:
    """Get the PostgreSQL type name for a given PyArrow field.

    Parameters
    ----------
    field : pyarrow.Field
        The PyArrow field containing type and metadata information

    Returns
    -------
    str
        The corresponding PostgreSQL type name

    Raises
    ------
    ValueError
        If the field's type is not supported

    Examples
    --------
    >>> import pyarrow as pa
    >>> field = pyarrow.field('timestamp_col', pyarrow.timestamp('us', tz='UTC'))
    >>> get_pg_type(field)
    'timestamptz'
    >>> field = pyarrow.field('int_list', pyarrow.list_(pyarrow.int32()))
    >>> get_pg_type(field)
    'int4 ARRAY'
    >>> field = pyarrow.field('dict_col', pyarrow.dictionary(pyarrow.int8(), pyarrow.string()))
    >>> get_pg_type(field)
    'text'
    """

    def _resolve_type(
        arrow_type: pyarrow.Field | pyarrow.DataType,
    ) -> pyarrow.Field | pyarrow.DataType | str:
        """Internal helper to resolve type, handling nested cases."""
        # Handle list types
        if pyarrow.types.is_list(arrow_type):
            value_type = _resolve_type(arrow_type.value_type)
            return f"{value_type} ARRAY"

        # Handle fixed size list types
        if pyarrow.types.is_fixed_size_list(arrow_type):
            value_type = _resolve_type(arrow_type.value_type)
            return f"{value_type} ARRAY"

        # Handle large list types
        if pyarrow.types.is_large_list(arrow_type):
            value_type = _resolve_type(arrow_type.value_type)
            return f"{value_type} ARRAY"

        # Handle Awkward byte arrays
        from awkward._connect.pyarrow.extn_types import AwkwardArrowType

        if isinstance(arrow_type, AwkwardArrowType):
            return "BYTEA"

        # TODO Consider adding support for these types, with testing.

        # # Handle dictionary types - use value type
        # if pyarrow.types.is_dictionary(arrow_type):
        #     return _resolve_type(arrow_type.value_type)

        # # Handle timestamp with timezone
        # if pyarrow.types.is_timestamp(arrow_type) and arrow_type.tz is not None:
        #     return "timestamptz"

        # Look up base type
        pg_type = ARROW_TO_PG_TYPES.get(arrow_type)
        if pg_type is None:
            raise ValueError(f"Unsupported PyArrow type: {arrow_type}")

        # TODO Consider adding support for these types, with testing.

        # # Special handling for time types with different units
        # if pyarrow.types.is_time(arrow_type):
        #     return "time"

        # # Special handling for timestamp types without timezone
        # if pyarrow.types.is_timestamp(arrow_type):
        #     return "timestamp"

        # # Special handling for duration/interval types with different units
        # if pyarrow.types.is_duration(arrow_type):
        #     return "interval"

        return pg_type

    return _resolve_type(field.type)


# Mapping between Arrow types and DuckDB column type names
ARROW_TO_DUCKDB_TYPES = {
    # Boolean
    pyarrow.bool_(): "BOOLEAN",
    # Integers
    pyarrow.int8(): "TINYINT",
    pyarrow.uint8(): "UTINYINT",
    pyarrow.int16(): "SMALLINT",
    pyarrow.uint16(): "USMALLINT",
    pyarrow.int32(): "INTEGER",
    pyarrow.uint32(): "UINTEGER",
    pyarrow.int64(): "BIGINT",
    pyarrow.uint64(): "UBIGINT",
    # Floating point
    # pyarrow.float16(): "REAL",  # Note: gets converted to float32 internally
    pyarrow.float32(): "REAL",
    pyarrow.float64(): "DOUBLE",
    # Decimal
    pyarrow.decimal128(precision=38, scale=9): "DECIMAL",
    pyarrow.decimal256(precision=76, scale=38): "DECIMAL",
    # String types
    pyarrow.string(): "VARCHAR",
    pyarrow.large_string(): "VARCHAR",
    # TODO Consider adding support for these types, with testing.
    # # Binary
    # pyarrow.binary(): 'BLOB',
    # pyarrow.large_binary(): 'BLOB',
    # # Temporal types
    # pyarrow.date32(): 'DATE',
    # pyarrow.date64(): 'DATE',
    # pyarrow.time32('s'): 'TIME',
    # pyarrow.time32('ms'): 'TIME',
    # pyarrow.time64('us'): 'TIME',
    # pyarrow.time64('ns'): 'TIME',
    # pyarrow.timestamp('s'): 'TIMESTAMP',
    # pyarrow.timestamp('ms'): 'TIMESTAMP',
    # pyarrow.timestamp('us'): 'TIMESTAMP',
    # pyarrow.timestamp('ns'): 'TIMESTAMP',
    # pyarrow.timestamp('us', tz='UTC'): 'TIMESTAMP WITH TIME ZONE',
    # # Interval/Duration
    # pyarrow.duration('s'): 'INTERVAL',
    # pyarrow.duration('ms'): 'INTERVAL',
    # pyarrow.duration('us'): 'INTERVAL',
    # pyarrow.duration('ns'): 'INTERVAL',
}


def arrow_field_to_duckdb_type(field: pyarrow.Field | pyarrow.DataType) -> str:
    """Get the DuckDB type name for a given PyArrow field.

    Parameters
    ----------
    field : Union[pyarrow.Field, pyarrow.DataType]
        The PyArrow field or type to convert

    Returns
    -------
    str
        The corresponding DuckDB type name

    Raises
    ------
    ValueError
        If the field's type is not supported or cannot be mapped

    Examples
    --------
    >>> import pyarrow as pa
    >>> get_duckdb_type(pyarrow.int32())
    'INTEGER'
    >>> get_duckdb_type(pyarrow.timestamp('us', tz='UTC'))
    'TIMESTAMP WITH TIME ZONE'
    >>> get_duckdb_type(pyarrow.list_(pyarrow.int32()))
    'INTEGER[]'
    >>> struct_type = pyarrow.struct([('x', pyarrow.int32()), ('y', pyarrow.string())])
    >>> get_duckdb_type(struct_type)
    'STRUCT(x INTEGER, y VARCHAR)'
    """

    def _resolve_type(
        arrow_type: pyarrow.Field | pyarrow.DataType,
    ) -> pyarrow.Field | pyarrow.DataType | str:
        """Internal helper to resolve type, handling nested cases."""
        # Handle decimal types with custom precision/scale
        if pyarrow.types.is_decimal(arrow_type):
            return f"DECIMAL({arrow_type.precision}, {arrow_type.scale})"

        # Handle list types (including large lists and fixed size lists)
        if (
            pyarrow.types.is_list(arrow_type)
            or pyarrow.types.is_large_list(arrow_type)
            or pyarrow.types.is_fixed_size_list(arrow_type)
        ):
            value_type = _resolve_type(arrow_type.value_type)
            return f"{value_type}[]"

        # TODO Consider adding support for these types, with testing.

        # # Handle fixed size binary
        # if pyarrow.types.is_fixed_size_binary(arrow_type):
        #     return f'BLOB({arrow_type.byte_width})'

        # # Handle dictionary types - use value type
        # if pyarrow.types.is_dictionary(arrow_type):
        #     return _resolve_type(arrow_type.value_type)

        # # Handle timestamp with timezone
        # if pyarrow.types.is_timestamp(arrow_type):
        #     if arrow_type.tz is not None:
        #         return 'TIMESTAMP WITH TIME ZONE'
        #     return 'TIMESTAMP'

        # # Handle struct types
        # if pyarrow.types.is_struct(arrow_type):
        #     fields = []
        #     for field in arrow_type:
        #         field_type = _resolve_type(field.type)
        #         fields.append(f'{field.name} {field_type}')
        #     return f'STRUCT({", ".join(fields)})'

        # # Handle map types
        # if pyarrow.types.is_map(arrow_type):
        #     key_type = _resolve_type(arrow_type.key_type)
        #     item_type = _resolve_type(arrow_type.item_type)
        #     return f'MAP({key_type}, {item_type})'

        # Look up base type
        duckdb_type = ARROW_TO_DUCKDB_TYPES.get(arrow_type)
        if duckdb_type is None:
            raise ValueError(f"Unsupported PyArrow type: {arrow_type}")
        return duckdb_type

    arrow_type = field.type if isinstance(field, pyarrow.Field) else field
    return _resolve_type(arrow_type)


ARROW_TO_SQLITE_TYPES: dict[pyarrow.Field, str] = {
    # Boolean - stored as INTEGER
    pyarrow.bool_(): "INTEGER",
    # Integers - all stored as INTEGER
    pyarrow.int8(): "INTEGER",
    pyarrow.uint8(): "INTEGER",
    pyarrow.int16(): "INTEGER",
    pyarrow.uint16(): "INTEGER",
    pyarrow.int32(): "INTEGER",
    pyarrow.uint32(): "INTEGER",
    pyarrow.int64(): "INTEGER",
    # pyarrow.uint64() not supported, may exceed SQLite INTEGER range
    # Floating point - stored as REAL
    # pyarrow.float16(): "REAL",
    pyarrow.float32(): "REAL",
    pyarrow.float64(): "REAL",
    # Decimal - stored as TEXT to preserve precision
    pyarrow.decimal128(precision=38, scale=9): "TEXT",
    pyarrow.decimal256(precision=76, scale=38): "TEXT",
    # String types - stored as TEXT
    pyarrow.string(): "TEXT",
    pyarrow.large_string(): "TEXT",
    # TODO Consider adding support for these types, with testing.
    # # Binary - stored as BLOB
    # pyarrow.binary(): 'BLOB',
    # pyarrow.large_binary(): 'BLOB',
    # pyarrow.fixed_size_binary_type(32): 'BLOB',
    # # Temporal types - stored as TEXT or INTEGER
    # pyarrow.date32(): 'TEXT',  # ISO8601 date string
    # pyarrow.date64(): 'TEXT',  # ISO8601 date string
    # pyarrow.time32('s'): 'TEXT',  # ISO8601 time string
    # pyarrow.time64('us'): 'TEXT',  # ISO8601 time string
    # pyarrow.timestamp('s'): 'INTEGER',  # Unix timestamp
    # pyarrow.timestamp('ms'): 'INTEGER',  # Unix timestamp
    # pyarrow.timestamp('us'): 'INTEGER',  # Unix timestamp
    # pyarrow.timestamp('ns'): 'INTEGER',  # Unix timestamp
    # pyarrow.timestamp('us', tz='UTC'): 'TEXT',  # ISO8601 timestamp with TZ
    # # Duration/Interval - stored as INTEGER (microseconds) or TEXT
    # pyarrow.duration('s'): 'INTEGER',
    # pyarrow.duration('ms'): 'INTEGER',
    # pyarrow.duration('us'): 'INTEGER',
    # pyarrow.duration('ns'): 'INTEGER'
}


def arrow_field_to_sqlite_type(field: pyarrow.Field | pyarrow.DataType) -> str:
    """Get the SQLite type name for a given PyArrow field.

    Parameters
    ----------
    field : Union[pyarrow.Field, pyarrow.DataType]
        The PyArrow field or type to convert

    Returns
    -------
    str
        The corresponding SQLite type name

    Raises
    ------
    ValueError
        If the field's type is not supported or cannot be mapped

    Examples
    --------
    >>> import pyarrow as pa
    >>> get_sqlite_type(pyarrow.int32())
    'INTEGER'
    >>> get_sqlite_type(pyarrow.string())
    'TEXT'
    >>> get_sqlite_type(pyarrow.timestamp('us', tz='UTC'))
    'TEXT'
    >>> get_sqlite_type(pyarrow.list_(pyarrow.int32()))
    'TEXT'  # JSON encoded array
    """

    def _resolve_type(arrow_type: pyarrow.DataType) -> str:
        # TODO Consider adding support for these, with tests.

        # Handle dictionary types - use value type
        # if pyarrow.types.is_dictionary(arrow_type):
        #     return _resolve_type(arrow_type.value_type)

        # Handle timestamp with timezone - store as TEXT
        # if pyarrow.types.is_timestamp(arrow_type) and arrow_type.tz is not None:
        #     return "TEXT"

        # Handle nested types (lists, structs, maps) - store as JSON TEXT
        # if (
        #     pyarrow.types.is_list(arrow_type)
        #     or pyarrow.types.is_struct(arrow_type)
        #     or pyarrow.types.is_map(arrow_type)
        #     or pyarrow.types.is_fixed_size_list(arrow_type)
        #     or pyarrow.types.is_large_list(arrow_type)
        # ):
        #     return "TEXT"  # JSON encoded

        # Look up base type
        sqlite_type = ARROW_TO_SQLITE_TYPES.get(arrow_type)
        if sqlite_type is None:
            raise ValueError(f"Unsupported PyArrow type: {arrow_type}")
        return sqlite_type

    arrow_type = field.type if isinstance(field, pyarrow.Field) else field
    return _resolve_type(arrow_type)


DIALECT_TO_TYPE_CONVERTER: dict[
    DIALECTS, Callable[[pyarrow.Field | pyarrow.DataType], str]
] = {
    "duckdb": arrow_field_to_duckdb_type,
    "sqlite": arrow_field_to_sqlite_type,
    "postgresql": arrow_field_to_pg_type,
}


def arrow_schema_to_column_defns(
    schema: pyarrow.Schema, dialect: DIALECTS
) -> dict[str, str]:
    """
    Given Arrow schema, return mapping of column names to type definitions.

    Example output: {'x': 'INTEGER NOT NULL'}
    """
    # Check for possible column name collisions when converted to lower case
    all_names = [field.name.lower() for field in schema]
    if len(all_names) != len(set(all_names)):
        raise ValueError("Column names must be unique when converted to lower case.")
    columns = {}
    converter = DIALECT_TO_TYPE_CONVERTER[dialect]
    for field in schema:
        is_safe_identifier(field.name, COLUMN_NAME_PATTERN, allow_reserved_words=True)
        sql_type = converter(field)
        nullable = "NULL" if field.nullable else "NOT NULL"
        columns[field.name.lower()] = f"{sql_type} {nullable}"
    return columns


def arrow_schema_to_create_table(
    schema: pyarrow.Schema, table_name: str, dialect: DIALECTS
) -> str:
    "Construct the CREATE TABLE statement"
    columns = arrow_schema_to_column_defns(schema, dialect)
    return (
        f'CREATE TABLE IF NOT EXISTS "{table_name}" ('
        + ",\n ".join(f'"{name}" {type_}' for name, type_ in columns.items())
        + ")"
    )


def is_safe_identifier(
    identifier: str,
    pattern: re.Pattern[str],
    allow_reserved_words: bool = True,
) -> bool:
    # According to https://www.postgresql.org/docs/current/sql-syntax-lexical.html#SQL-SYNTAX-IDENTIFIERS,
    # the maximum bytes for an identifier is 63 with PostgreSQL. This is the smallest limit across supported
    # databases (PostgreSQL, SQLite, DuckDB).
    bytes_length = len(identifier.encode("utf-8"))
    if bytes_length > 63:
        raise UnsafeIdentifier(
            f'Invalid SQL identifier "{identifier}": max bytes is 63 but identifier has {bytes_length} bytes'
        )

    if not allow_reserved_words and identifier.lower() in RESERVED_WORDS:
        raise UnsafeIdentifier(
            f'Reserved SQL keywords are not allowed in identifiers, "{identifier}"'
        )

    if pattern.match(identifier) is None:
        raise UnsafeIdentifier(f'Malformed SQL identifier "{identifier}"')

    if match := FORBIDDEN_CHARACTERS.search(identifier):
        raise UnsafeIdentifier(
            f'Invalid SQL identifier "{identifier}" '
            f"contains forbidden character(s): {', '.join(match.groups())}"
        )

    return True
