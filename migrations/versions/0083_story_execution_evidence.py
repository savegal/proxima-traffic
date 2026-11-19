"""Retain story evidence, mode and quotas independently of deletable orders."""

import json

import sqlalchemy as sa
from alembic import op

revision = "0083_story_execution_evidence"
down_revision = "0082_direct_service_evidence"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("story_tagging_campaigns", sa.Column(
        "contact_cooldown_days", sa.Integer(), nullable=False, server_default="0"
    ))
    op.add_column("story_viewer_tasks", sa.Column("updated_at", sa.DateTime(timezone=True)))
    op.execute(sa.text(
        "UPDATE story_viewer_tasks SET updated_at=COALESCE(finished_at,started_at,created_at)"
    ))
    for table in ("story_tagging_campaigns", "story_viewer_campaigns"):
        op.add_column(table, sa.Column("request_key", sa.String(100)))
        op.add_column(table, sa.Column("request_signature", sa.String(64)))
        op.create_index(f"ix_{table}_request_key", table, ["request_key"], unique=True)
    for table in ("story_tagging_tasks", "story_viewer_tasks"):
        op.add_column(table, sa.Column("dispatch_started_at", sa.DateTime(timezone=True)))
        op.execute(sa.text(
            f"UPDATE {table} SET dispatch_started_at=COALESCE(started_at, created_at) "
            "WHERE status IN ('RUNNING','running')"
        ))
    op.create_table(
        "story_execution_receipts",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("receipt_key", sa.String(200), nullable=False, unique=True),
        sa.Column("kind", sa.String(16), nullable=False),
        sa.Column("campaign_id", sa.Integer(), nullable=False),
        sa.Column("campaign_name", sa.String(150), nullable=False),
        sa.Column("task_id", sa.Integer(), nullable=False),
        sa.Column("account_id", sa.Integer(), sa.ForeignKey("accounts.id", ondelete="SET NULL")),
        sa.Column(
            "subscriber_id", sa.Integer(), sa.ForeignKey("subscribers.id", ondelete="SET NULL")
        ),
        sa.Column("telegram_user_id", sa.BigInteger()),
        sa.Column("simulated", sa.Boolean()),
        sa.Column("quota_units", sa.Integer(), nullable=False),
        sa.Column("confirmed_units", sa.Integer(), nullable=False),
        sa.Column("story_id", sa.Integer()),
        sa.Column("story_ids_json", sa.Text(), nullable=False),
        sa.Column("tagged_subscriber_ids_json", sa.Text(), nullable=False),
        sa.Column("requested_subscriber_ids_json", sa.Text(), nullable=False),
        sa.Column("reaction_sent", sa.Boolean(), nullable=False),
        sa.Column("reaction_emoji", sa.String(20)),
        sa.Column("error_code", sa.String(100)),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("next_action_at", sa.DateTime(timezone=True)),
    )
    for name, columns in (
        ("daily", ["kind", "account_id", "simulated", "created_at"]),
        ("recipient", ["account_id", "subscriber_id", "kind"]),
        ("campaign", ["kind", "campaign_id"]),
    ):
        op.create_index(f"ix_story_receipt_{name}", "story_execution_receipts", columns)
    connection = op.get_bind()
    # Preserve historical claims and their original mode. This does not upgrade
    # old evidence to a fresh Telegram read-back receipt.
    for kind in ("tagging", "viewer"):
        predicate = "t.story_id > 0" if kind == "tagging" else "t.stories_viewed > 0"
        rows = connection.execute(sa.text(
            f"SELECT t.*, c.name, c.simulated FROM story_{kind}_tasks t "
            f"JOIN story_{kind}_campaigns c ON c.id=t.campaign_id WHERE {predicate}"
        )).mappings()
        for row in rows:
            viewed_ids, tagged_ids = [], []
            if kind == "viewer":
                viewed_ids = list(connection.execute(sa.text(
                    "SELECT story_id FROM story_viewer_records WHERE campaign_id=:campaign "
                    "AND account_id=:account AND subscriber_id=:subscriber ORDER BY story_id"
                ), {"campaign": row["campaign_id"], "account": row["account_id"],
                    "subscriber": row["subscriber_id"]}).scalars())
            else:
                tagged_ids = list(connection.execute(sa.text(
                    "SELECT subscriber_id FROM story_tagging_mention_states "
                    "WHERE campaign_id=:campaign AND story_id=:story"
                ), {"campaign": row["campaign_id"], "story": row["story_id"]}).scalars())
            units = row["stories_viewed"] if kind == "viewer" else 1
            # Insert textual SQL datetimes without inventing a timezone or an
            # execution timestamp that wasn't present in the saved result.
            connection.execute(sa.text(
                "INSERT INTO story_execution_receipts "
                "(receipt_key,kind,campaign_id,campaign_name,task_id,account_id,subscriber_id,"
                "simulated,quota_units,confirmed_units,story_id,story_ids_json,"
                "tagged_subscriber_ids_json,requested_subscriber_ids_json,"
                "reaction_sent,reaction_emoji,error_code,created_at) "
                "VALUES (:key,:kind,:campaign,:name,:task,:account,:subscriber,:mode,:units,"
                ":units,:story,:viewed,:tagged,'[]',:reacted,:emoji,:error,:created)"
            ), {
                "key": f"legacy:{kind}:{row['id']}", "kind": kind,
                "campaign": row["campaign_id"], "name": row["name"], "task": row["id"],
                "account": row["account_id"],
                "subscriber": row["subscriber_id"] if kind == "viewer" else None,
                "mode": row["simulated"], "units": units,
                "story": row["story_id"] if kind == "tagging" else None,
                "viewed": json.dumps(viewed_ids), "tagged": json.dumps(tagged_ids),
                "reacted": row["reaction_sent"] if kind == "viewer" else False,
                "emoji": row["reaction_emoji"] if kind == "viewer" else None,
                "error": row["error_code"],
                "created": row["finished_at"] or row["started_at"] or row["created_at"],
            })


def downgrade() -> None:
    op.drop_table("story_execution_receipts")
    for table in ("story_tagging_tasks", "story_viewer_tasks"):
        op.drop_column(table, "dispatch_started_at")
    op.drop_column("story_viewer_tasks", "updated_at")
    op.drop_column("story_tagging_campaigns", "contact_cooldown_days")
    for table in ("story_tagging_campaigns", "story_viewer_campaigns"):
        op.drop_index(f"ix_{table}_request_key", table_name=table)
        op.drop_column(table, "request_signature")
        op.drop_column(table, "request_key")
