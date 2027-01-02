"""Add version column to nodes for optimistic concurrency control.

Revision ID: 196195acf5ee
Revises: bfbcd5d137d0
"""

import sqlalchemy as sa
from alembic import op

revision = "196195acf5ee"
down_revision = "bfbcd5d137d0"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "nodes",
        sa.Column(
            "version",
            sa.Integer(),
            nullable=False,
            server_default="1",
        ),
    )


def downgrade():
    op.drop_column("nodes", "version")