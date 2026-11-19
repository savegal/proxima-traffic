"""Add invite request_key, story audience segments, and story progression indexes."""

import sqlalchemy as sa
from alembic import op

revision = "0085_subscriber_monetization_upgrades"
down_revision = "0084_story_sender_identity"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "subscriber_invite_launches",
        sa.Column("request_key", sa.String(length=100), nullable=True),
    )
    op.create_index(
        "uq_subscriber_invite_launch_request_key",
        "subscriber_invite_launches",
        ["request_key"],
        unique=True,
    )
    op.add_column(
        "story_tagging_campaigns",
        sa.Column(
            "segment",
            sa.String(length=16),
            nullable=False,
            server_default="ALL",
        ),
    )
    op.add_column(
        "story_viewer_campaigns",
        sa.Column(
            "segment",
            sa.String(length=16),
            nullable=False,
            server_default="ALL",
        ),
    )
    op.create_index(
        "ix_story_viewer_tasks_subscriber",
        "story_viewer_tasks",
        ["subscriber_id", "status", "created_at"],
    )
    op.create_index(
        "ix_story_receipt_recipient_uid",
        "story_execution_receipts",
        ["kind", "telegram_user_id"],
    )


def downgrade() -> None:
    op.drop_index("ix_story_receipt_recipient_uid", table_name="story_execution_receipts")
    op.drop_index("ix_story_viewer_tasks_subscriber", table_name="story_viewer_tasks")
    op.drop_column("story_viewer_campaigns", "segment")
    op.drop_column("story_tagging_campaigns", "segment")
    op.drop_index(
        "uq_subscriber_invite_launch_request_key",
        table_name="subscriber_invite_launches",
    )
    op.drop_column("subscriber_invite_launches", "request_key")
