"""data_source: add desired_state column.

Lets the data-sources reconcile loop recreate connectors lost with the Kafka
broker in the state the operator left them (see
src/backend/enterprise/data_sources/api/sources/reconcile.py). Existing rows
default to RUNNING: their pause state was never persisted.

Revision ID: 0011
Revises: 0010
Create Date: 2026-11-27
"""

import sqlalchemy as sa

from alembic import op

revision = "0011"
down_revision = "0010"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "data_source",
        sa.Column(
            "desired_state",
            sa.Text(),
            nullable=False,
            server_default="RUNNING",
        ),
    )


def downgrade() -> None:
    op.drop_column("data_source", "desired_state")
