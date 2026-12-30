import typer

storage_app = typer.Typer(no_args_is_help=True)


@storage_app.command("create-missing-indexes")
def create_missing_indexes(
    storage_uri: str = typer.Argument(
        ..., help="The URI of the SQL storage database, with credentials"
    ),
    database_uri: str = typer.Argument(..., help="The URI of the catalog database"),
):
    """Create the missing indexes on existing tables in SQL storage.

    Tiled 0.2.25 and older left most tables in SQL storage without indexes.
    Reading those tables is slow, and they accept duplicate rows. Run this once
    for each SQL storage, after all servers have been upgraded. The servers can
    keep running on PostgreSQL, where the indexes are built without blocking writes.

    This command is temporary and may be removed in a future release. New
    storage does not need it.
    """
    import asyncio

    from sqlalchemy import select
    from sqlalchemy.ext.asyncio import create_async_engine

    from ..adapters import sql
    from ..catalog.orm import DataSource
    from ..mimetypes import RAGGED_SQL_MIMETYPE, TILED_SQL_TABLE_MIMETYPE
    from ..storage import parse_storage
    from ..utils import ensure_specified_sql_driver

    async def read_primary_keys():
        # The primary key of a table is recorded only in the catalog.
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
    for table_name, name, created in sql.create_missing_indexes(storage, primary_keys):
        if created:
            typer.echo(f"Created index {name} on table {table_name}.", err=True)
        else:
            has_duplicates.append(table_name)
    storage.dispose()
    if has_duplicates:
        typer.echo(
            "These tables have duplicate rows, so their unique index was not "
            "created. Remove the duplicates and run this command again: "
            f"{', '.join(has_duplicates)}",
            err=True,
        )
        raise typer.Exit(1)
