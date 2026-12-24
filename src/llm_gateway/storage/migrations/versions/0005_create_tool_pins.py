"""Create tool_pins: the approved definition of each upstream tool, and the latest change.

Revision ID: 0005
Revises: 0004
Create Date: 2026-12-24
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0005"
down_revision: str | None = "0004"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.create_table(
        "tool_pins",
        sa.Column("server", sa.Text(), nullable=False),
        sa.Column("tool", sa.Text(), nullable=False),
        sa.Column("approved_fingerprint", sa.Text(), nullable=True),
        sa.Column("approved_definition", sa.Text(), nullable=True),
        sa.Column("approved_by", sa.Text(), nullable=True),
        sa.Column("approved_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("pending_fingerprint", sa.Text(), nullable=True),
        sa.Column("pending_definition", sa.Text(), nullable=True),
        sa.Column("pending_seen_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "num_nulls(approved_fingerprint, approved_definition, approved_by, approved_at)"
            " IN (0, 4)",
            name="ck_tool_pins_approved_whole",
        ),
        sa.CheckConstraint(
            "num_nulls(pending_fingerprint, pending_definition, pending_seen_at) IN (0, 3)",
            name="ck_tool_pins_pending_whole",
        ),
        sa.PrimaryKeyConstraint("server", "tool", name="pk_tool_pins"),
    )


def downgrade() -> None:
    op.drop_table("tool_pins")
