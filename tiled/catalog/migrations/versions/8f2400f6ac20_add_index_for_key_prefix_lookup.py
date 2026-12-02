"""Add index on (parent, key) for key prefix lookup

Revision ID: 8f2400f6ac20
Revises: bfbcd5d137d0
Create Date: 2026-11-24 22:00:00.000000

See https://github.com/bluesky/tiled/issues/1676
"""

import logging

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "8f2400f6ac20"
down_revision = "bfbcd5d137d0"
branch_labels = None
depends_on = None

# The server does not need this index in order to work, so this migration may
# be applied after the new server version is deployed.
required_at_startup = False

INDEX_NAME = "ix_nodes_parent_key_pattern"
# The column list as pg_get_indexdef renders it; used to recognize an index
# that was built beforehand by hand.
INDEX_COLUMNS = "(parent, key varchar_pattern_ops)"

logger = logging.getLogger(__name__)
logger.setLevel("INFO")
handler = logging.StreamHandler()
handler.setLevel("DEBUG")
handler.setFormatter(logging.Formatter("%(message)s"))
logger.addHandler(handler)


def _existing_index(connection):
    """
    Return (valid, definition) for the index, or None if it does not exist.

    A CREATE INDEX CONCURRENTLY that failed or was cancelled leaves behind an
    index that is not valid: no query can use it, but every write to `nodes`
    still maintains it.
    """
    return connection.execute(
        sa.text(
            "SELECT indisvalid, pg_get_indexdef(indexrelid) FROM pg_index "
            f"WHERE indexrelid = to_regclass('{INDEX_NAME}')"
        )
    ).first()


def upgrade():
    # PostgreSQL only: SQLite evaluates key_like with substr/instr, which no index serves.
    connection = op.get_bind()
    if connection.dialect.name != "postgresql":
        return
    # CONCURRENTLY cannot run inside a transaction. This block commits the
    # migration transaction, runs in autocommit, and begins a new transaction afterwards.
    with op.get_context().autocommit_block():
        existing = _existing_index(connection)
        if existing is not None:
            valid, definition = existing
            if valid and definition.endswith(INDEX_COLUMNS):
                logger.info(f"The index {INDEX_NAME} already exists. Nothing to do.")
                return
            # IF NOT EXISTS would accept this index as it is, so remove it.
            reason = "is not valid" if not valid else "has a different definition"
            logger.info(f"The index {INDEX_NAME} exists but {reason}. Dropping it...")
            op.drop_index(INDEX_NAME, table_name="nodes", postgresql_concurrently=True)
        logger.info(
            f"Building the index {INDEX_NAME} concurrently. Writes to the catalog "
            "continue meanwhile. This takes minutes on a large catalog, and "
            "waits for open transactions to finish. If it is interrupted, rerun the "
            "upgrade: it drops the partial index and builds it again."
        )
        op.create_index(
            INDEX_NAME,
            "nodes",
            ["parent", "key"],
            postgresql_ops={"key": "varchar_pattern_ops"},
            postgresql_concurrently=True,
            if_not_exists=True,
        )
        logger.info(f"Built the index {INDEX_NAME}.")


def downgrade():
    if op.get_bind().dialect.name != "postgresql":
        return
    with op.get_context().autocommit_block():
        op.drop_index(
            INDEX_NAME, table_name="nodes", postgresql_concurrently=True, if_exists=True
        )
