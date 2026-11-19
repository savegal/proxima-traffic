"""Add the global hidden-mention blacklist.

Revision ID: 0051_global_mention_blacklist
Revises: 0050_channel_comment_reliability
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0051_global_mention_blacklist"
down_revision: str | None = "0050_channel_comment_reliability"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # A stop-list belongs to the operator's database. Fresh installations can
    # import their own list, and existing databases keep their saved entries.
    op.create_table(
        "mention_blacklist_entries",
        sa.Column("telegram_user_id", sa.BigInteger(), nullable=False),
        sa.Column("source", sa.String(length=100), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("telegram_user_id"),
    )


def downgrade() -> None:
    op.drop_table("mention_blacklist_entries")
