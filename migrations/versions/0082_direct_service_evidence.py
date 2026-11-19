"""Keep observed private-chat timers without inventing evidence for old tasks."""

import sqlalchemy as sa
from alembic import op

revision = "0082_direct_service_evidence"
down_revision = "0081_story_execution_reliability"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "direct_message_tasks",
        sa.Column("previous_auto_delete_seconds", sa.Integer(), nullable=True),
    )
    op.add_column(
        "direct_message_tasks",
        sa.Column("confirmed_auto_delete_seconds", sa.Integer(), nullable=True),
    )
    op.add_column(
        "direct_message_tasks",
        sa.Column("setting_checked_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("direct_message_tasks", "setting_checked_at")
    op.drop_column("direct_message_tasks", "confirmed_auto_delete_seconds")
    op.drop_column("direct_message_tasks", "previous_auto_delete_seconds")
