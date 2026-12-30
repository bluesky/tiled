from tiled.catalog import in_memory
from tiled.server.app import build_app
from tiled.utils import ensure_uri


def build_writable_app(tmp_path, **kwargs):
    """An in-process Tiled app with writable file and SQL (appendable-table) storage.

    The catalog is a named in-memory database. In-memory catalogs without a
    name share one database, and an app drops it when it shuts down. The
    keyword arguments are passed to `build_app`.
    """
    catalog = in_memory(
        named_memory=tmp_path.name,
        writable_storage=[
            ensure_uri(tmp_path / "data"),
            f"duckdb:///{tmp_path / 'data.duckdb'}",
        ],
    )
    return build_app(catalog, **kwargs)
