"""Retain Telegram identities across local sender and recipient removal."""

import sqlalchemy as sa
from alembic import op

revision = "0084_story_sender_identity"
down_revision = "0083_story_execution_evidence"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "story_execution_receipts", sa.Column("sender_telegram_user_id", sa.BigInteger())
    )
    for column in ("tagged_telegram_user_ids_json", "requested_telegram_user_ids_json"):
        op.add_column("story_execution_receipts", sa.Column(
            column, sa.Text(), nullable=False, server_default="[]"
        ))
    op.execute(sa.text(
        "UPDATE story_execution_receipts SET sender_telegram_user_id="
        "(SELECT telegram_user_id FROM accounts WHERE accounts.id="
        "story_execution_receipts.account_id AND telegram_user_id > 0)"
    ))
    op.execute(sa.text(
        "UPDATE story_execution_receipts SET telegram_user_id="
        "(SELECT telegram_user_id FROM subscribers WHERE subscribers.id="
        "story_execution_receipts.subscriber_id) "
        "WHERE kind='viewer' AND telegram_user_id IS NULL"
    ))
    for prefix in ("tagged", "requested"):
        op.execute(sa.text(
            f"UPDATE story_execution_receipts SET {prefix}_telegram_user_ids_json="
            "(SELECT json_group_array(s.telegram_user_id) "
            f"FROM json_each(story_execution_receipts.{prefix}_subscriber_ids_json) j "
            "JOIN subscribers s ON s.id=CAST(j.value AS INTEGER)) WHERE kind='tagging'"
        ))
    op.create_index(
        "ix_story_receipt_sender_identity", "story_execution_receipts",
        ["kind", "sender_telegram_user_id", "simulated", "created_at"],
    )


def downgrade() -> None:
    op.drop_index("ix_story_receipt_sender_identity", table_name="story_execution_receipts")
    op.drop_column("story_execution_receipts", "requested_telegram_user_ids_json")
    op.drop_column("story_execution_receipts", "tagged_telegram_user_ids_json")
    op.drop_column("story_execution_receipts", "sender_telegram_user_id")
