from pathlib import Path

import typer

from ._serve import serve_catalog

catalog_app = typer.Typer(no_args_is_help=True)
# Support both `tiled serve catalog` and `tiled catalog serve` as synonyms
# because I cannot decide which is right.
catalog_app.command("serve")(serve_catalog)
DEFAULT_SQLITE_CATALOG_FILENAME = "catalog.db"


@catalog_app.command("init")
def init(
    database: str = typer.Argument(
        Path.cwd() / DEFAULT_SQLITE_CATALOG_FILENAME, help="A filepath or database URI"
    ),
    if_not_exists: bool = typer.Option(
        False,
        help=(
            "By default, it is an error if a database is already initialized."
            "Set this flag to be permissive and return without an error."
        ),
    ),
):
    """
    Initialize a database as a Tiled Catalog.

    Examples:

    # Using a simple local file as an embedded "database" (SQLite)
    tiled init catalog.db
    tiled init path/to/catalog.db
    tiled init sqlite:////path/to/catalog.db

    # Using a client/serve database engine (PostgreSQL)
    tiled init postgresql://username:password@localhost/database_name:5432
    """
    from sqlalchemy.engine import make_url

    from ..catalog.core import initialize_catalog_database
    from ..utils import ensure_specified_sql_driver

    database = ensure_specified_sql_driver(database)
    redacted_url = make_url(database)._replace(password="[redacted]")
    if initialize_catalog_database(database):
        typer.echo(f"Database {redacted_url} is new. Created tables.", err=True)
        typer.echo("Database initialized.", err=True)
    elif not if_not_exists:
        typer.echo(f"Database at {redacted_url} is already initialized.", err=True)
        raise typer.Abort()


@catalog_app.command("upgrade-database")
def upgrade_database(
    database_uri: str,
    revision: str | None = typer.Argument(
        None,
        help="The ID of a revision to upgrade to. By default, upgrade to the latest one.",
    ),
):
    """
    Upgrade the catalog database schema to the latest version.
    """
    import asyncio

    from sqlalchemy.ext.asyncio import create_async_engine

    from ..alembic_utils import get_current_revision, upgrade
    from ..catalog.alembic_constants import ALEMBIC_DIR, ALEMBIC_INI_TEMPLATE_PATH
    from ..catalog.core import ALL_REVISIONS
    from ..utils import ensure_specified_sql_driver

    database_uri = ensure_specified_sql_driver(database_uri)

    async def do_setup():
        engine = create_async_engine(database_uri)
        redacted_url = engine.url._replace(password="[redacted]")
        current_revision = await get_current_revision(engine, ALL_REVISIONS)
        await engine.dispose()
        if current_revision is None:
            # Create tables and stamp (alembic) revision.
            typer.echo(
                f"Database {redacted_url} has not been initialized. Use `tiled catalog init`.",
                err=True,
            )
            raise typer.Abort()

    asyncio.run(do_setup())
    upgrade(ALEMBIC_INI_TEMPLATE_PATH, ALEMBIC_DIR, database_uri, revision or "head")


@catalog_app.command("downgrade-database")
def downgrade_database(
    database_uri: str,
    revision: str = typer.Argument(..., help="The ID of a revision to downgrade to."),
):
    """
    Upgrade the catalog database schema to the latest version.
    """
    import asyncio

    from sqlalchemy.ext.asyncio import create_async_engine

    from ..alembic_utils import downgrade, get_current_revision
    from ..catalog.alembic_constants import ALEMBIC_DIR, ALEMBIC_INI_TEMPLATE_PATH
    from ..catalog.core import ALL_REVISIONS
    from ..utils import ensure_specified_sql_driver

    database_uri = ensure_specified_sql_driver(database_uri)

    async def do_setup():
        engine = create_async_engine(database_uri)
        redacted_url = engine.url._replace(password="[redacted]")
        current_revision = await get_current_revision(engine, ALL_REVISIONS)
        await engine.dispose()
        if current_revision is None:
            # Create tables and stamp (alembic) revision.
            typer.echo(
                f"Database {redacted_url} has not been initialized. Use `tiled catalog init`.",
                err=True,
            )
            raise typer.Abort()

    asyncio.run(do_setup())
    downgrade(ALEMBIC_INI_TEMPLATE_PATH, ALEMBIC_DIR, database_uri, revision)


@catalog_app.command("create-storage-indexes")
def create_storage_indexes(
    database_uri: str = typer.Argument(..., help="The URI of the catalog database"),
    storage_uri: str = typer.Argument(
        ..., help="The URI of the SQL storage database, with credentials"
    ),
):
    """
    Create the indexes that tables in SQL storage lack.

    Tables created by Tiled 0.2.25 or older may lack indexes, which makes reading
    them slow and lets duplicate rows in. Run this once per SQL storage, after all
    servers have been upgraded. It can run while the servers are running: on
    PostgreSQL the indexes are built without blocking writes.
    """
    import asyncio

    from sqlalchemy import select
    from sqlalchemy.ext.asyncio import create_async_engine

    from ..adapters.sql import create_missing_indexes
    from ..catalog.orm import DataSource
    from ..mimetypes import RAGGED_SQL_MIMETYPE, TILED_SQL_TABLE_MIMETYPE
    from ..storage import parse_storage
    from ..utils import ensure_specified_sql_driver

    async def read_primary_keys():
        # Only the catalog knows the primary key of a table.
        engine = create_async_engine(ensure_specified_sql_driver(database_uri))
        async with engine.connect() as conn:
            rows = await conn.execute(
                select(
                    DataSource.mimetype,
                    DataSource.parameters["table_name"].as_string(),
                    DataSource.parameters["primary_key"].as_json(),
                )
                .where(
                    DataSource.mimetype.in_(
                        [TILED_SQL_TABLE_MIMETYPE, RAGGED_SQL_MIMETYPE]
                    )
                )
                .distinct()
            )
            primary_keys = {}
            for mimetype, table_name, primary_key in rows:
                if mimetype == RAGGED_SQL_MIMETYPE:
                    primary_key = ["chunk_index"]
                primary_keys[table_name] = primary_keys.get(table_name) or primary_key
        await engine.dispose()
        return primary_keys

    primary_keys = asyncio.run(read_primary_keys())
    storage = parse_storage(storage_uri)
    has_duplicates = []
    for table_name, name, created in create_missing_indexes(storage, primary_keys):
        if created:
            typer.echo(f"Created index {name} on table {table_name}.", err=True)
        else:
            has_duplicates.append(table_name)
    storage.dispose()
    if has_duplicates:
        typer.echo(
            "These tables hold rows with the same primary key in one dataset, so "
            "their unique index was not created. Remove the duplicates and run "
            f"this again: {', '.join(has_duplicates)}",
            err=True,
        )
        raise typer.Exit(1)
