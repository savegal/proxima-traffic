"""Mode-separated story totals and read-only, paginated order results."""

import json
from dataclasses import dataclass

from sqlalchemy import Integer, func, select

from proxima_traffic.models import (
    Account,
    StoryExecutionReceipt,
    StoryTaggingCampaign,
    StoryTaggingTask,
    StoryViewerCampaign,
    StoryViewerTask,
    Subscriber,
    ensure_utc,
)


async def story_receipt_totals(session, kind):
    rows = await session.execute(
        select(
            StoryExecutionReceipt.simulated,
            func.coalesce(func.sum(StoryExecutionReceipt.confirmed_units), 0),
            func.coalesce(func.sum(StoryExecutionReceipt.reaction_sent.cast(Integer)), 0),
            func.coalesce(func.sum(func.json_array_length(
                StoryExecutionReceipt.tagged_subscriber_ids_json
            )), 0),
        ).where(StoryExecutionReceipt.kind == kind)
        .group_by(StoryExecutionReceipt.simulated)
    )
    return {mode: (int(units), int(reactions), int(tags)) for mode, units, reactions, tags in rows}


@dataclass(frozen=True, slots=True)
class StoryResultPage:
    kind: str
    campaign_id: int
    campaign_name: str
    simulated: bool | None
    total: int
    page: int
    page_size: int
    items: tuple[dict, ...]

    @property
    def pages(self):
        return max(1, (self.total + self.page_size - 1) // self.page_size)


async def list_story_results(factory, kind, campaign_id, page=0, page_size=5):
    if kind not in {"tagging", "viewer"}:
        raise ValueError("Неизвестный тип заказа историй")
    Task, Campaign = (
        (StoryViewerTask, StoryViewerCampaign) if kind == "viewer"
        else (StoryTaggingTask, StoryTaggingCampaign)
    )
    async with factory() as session:
        campaign = await session.get(Campaign, campaign_id)
        if campaign is None:
            raise ValueError("Заказ не найден")
        total = int(await session.scalar(select(func.count(Task.id)).where(
            Task.campaign_id == campaign_id
        )) or 0)
        page_size = 1 if kind == "tagging" else max(1, min(5, page_size))
        page = min(max(0, page), max(0, (total - 1) // page_size))
        rows = await session.execute(
            select(Task, Account.label)
            .outerjoin(Account, Account.id == Task.account_id)
            .where(Task.campaign_id == campaign_id).order_by(Task.id.desc())
            .offset(page * page_size).limit(page_size)
        )
        items = []
        for task, label in rows:
            receipt_key = f"{kind}:{task.id}:{ensure_utc(task.created_at).isoformat()}"
            receipt = await session.scalar(select(StoryExecutionReceipt).where(
                StoryExecutionReceipt.receipt_key == receipt_key
            ))
            if receipt is None:
                legacy = await session.scalar(select(StoryExecutionReceipt).where(
                    StoryExecutionReceipt.receipt_key == f"legacy:{kind}:{task.id}",
                    StoryExecutionReceipt.kind == kind,
                    StoryExecutionReceipt.campaign_id == campaign.id,
                    StoryExecutionReceipt.account_id == task.account_id,
                    StoryExecutionReceipt.simulated == campaign.simulated
                    if campaign.simulated is not None
                    else StoryExecutionReceipt.simulated.is_(None),
                ))
                # SQLite can reuse task/order IDs after deletion. A historical
                # receipt also has to match the saved event and result, not just IDs.
                if legacy and ensure_utc(legacy.created_at) == ensure_utc(
                    task.finished_at or task.started_at or task.created_at
                ) and (
                    (kind == "viewer" and legacy.subscriber_id == task.subscriber_id
                     and legacy.confirmed_units == task.stories_viewed)
                    or (kind == "tagging" and legacy.story_id == task.story_id
                        and legacy.confirmed_units == 1)
                ):
                    receipt = legacy
            ids = [task.subscriber_id] if kind == "viewer" else json.loads(
                receipt.tagged_subscriber_ids_json if receipt and receipt.confirmed_units
                else task.tagged_subscriber_ids_json
            )
            profiles = list(await session.execute(
                select(Subscriber.telegram_user_id, Subscriber.username)
                .where(Subscriber.id.in_(ids)).order_by(Subscriber.id).limit(50)
            )) if ids else []
            items.append({
                "id": task.id, "status": task.status.value, "account_id": task.account_id,
                "account_label": label, "profiles": profiles,
                "error_code": task.error_code, "error": task.error,
                "finished_at": task.finished_at, "scheduled_for": task.scheduled_for,
                "dispatched": task.dispatch_started_at is not None,
                "views": task.stories_viewed if kind == "viewer" else 0,
                "found": task.stories_found if kind == "viewer" else 0,
                "reaction": (
                    task.reaction_emoji if kind == "viewer" and task.reaction_sent else None
                ),
                "story_id": task.story_id if kind == "tagging" else None,
                "story_url": task.story_url if kind == "tagging" else None,
                "tagged": len(json.loads(receipt.tagged_subscriber_ids_json))
                if kind == "tagging" and receipt else None,
                "story_ids": json.loads(receipt.story_ids_json) if receipt else [],
            })
    return StoryResultPage(
        kind, campaign_id, campaign.name, campaign.simulated,
        total, page, page_size, tuple(items),
    )
