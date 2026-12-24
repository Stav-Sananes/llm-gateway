"""Let a client cancel its held call: approvals.cancel_ref, and the cancels that came early.

Only additions, so the previous release keeps working on this schema.

Revision ID: 0006
Revises: 0005
Create Date: 2026-12-24
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0006"
down_revision: str | None = "0005"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.add_column("approvals", sa.Column("cancel_ref", sa.Text(), nullable=True))
    op.create_table(
        "cancelled_calls",
        sa.Column("tenant_id", sa.Uuid(), nullable=False),
        sa.Column("cancel_ref", sa.Text(), nullable=False),
        sa.Column("cancelled_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(
            ["tenant_id"], ["tenants.id"], name="fk_cancelled_calls_tenant_id_tenants"
        ),
        sa.PrimaryKeyConstraint("tenant_id", "cancel_ref", name="pk_cancelled_calls"),
    )


def downgrade() -> None:
    op.drop_table("cancelled_calls")
    op.drop_column("approvals", "cancel_ref")
