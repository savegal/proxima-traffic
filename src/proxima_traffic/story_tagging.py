"""Story tagging service and background execution worker.

Publishes public Telegram stories and verifies their caption and mention entities.
"""

from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from proxima_traffic.blacklist_import import subscriber_blacklisted_condition
from proxima_traffic.config import Settings
from proxima_traffic.content import resolve_media_path
from proxima_traffic.gateways import MessageGateway
from proxima_traffic.models import (
    Account,
    AuditEvent,
    StoryCampaignStatus,
    StoryTaggingAccount,
    StoryTaggingCampaign,
    StoryTaggingMentionState,
    StoryTaggingTask,
    StoryTaskStatus,
    Subscriber,
    SubscriberList,
    SubscriberListMember,
    SubscriberListStatus,
    SubscriberSegment,
    ensure_utc,
    utc_now,
)
from proxima_traffic.story_content import (
    pack_story_mentions,
    prepare_story_photo,
    story_video_attributes,
    utf16_length,
)
from proxima_traffic.story_reports import list_story_results, story_receipt_totals
from proxima_traffic.story_runtime import (
    StoryWorker,
    existing_story_request,
    insert_story_tasks,
    lock_story_queue,
    recent_story_mentions,
    story_accounts,
    story_request_signature,
    story_sender_unavailable,
    validate_story_name,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class StoryTaggingDashboard:
    campaign_count: int
    active_campaign_count: int
    total_tasks: int
    succeeded_tasks: int
    failed_tasks: int
    total_tagged_users: int
    simulated: bool = False
    skipped_tasks: int = 0
    live_stories: int = 0
    simulated_stories: int = 0
    unknown_stories: int = 0
    live_tags: int = 0
    simulated_tags: int = 0
    unknown_tags: int = 0


@dataclass(frozen=True, slots=True)
class StoryTaggingCampaignView:
    id: int
    name: str
    subscriber_list_id: int
    subscriber_list_name: str
    media_path: str
    media_kind: str
    media_name: str | None
    caption: str
    tags_per_story: int
    total_target_tags: int
    daily_limit_per_account: int
    cooldown_seconds: int
    status: StoryCampaignStatus
    enabled: bool
    created_at: datetime
    total_tasks: int
    succeeded_tasks: int
    failed_tasks: int
    tagged_count: int
    last_story_url: str | None
    simulated: bool | None = True
    last_error: str | None = None
    next_run_at: datetime | None = None
    skipped_tasks: int = 0
    contact_cooldown_days: int = 0
    segment: SubscriberSegment = SubscriberSegment.ALL


class StoryTaggingService:
    """Manages story tagging campaigns, subscriber targeting, and background worker."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        gateway: MessageGateway,
        settings: Settings,
    ) -> None:
        self._session_factory = session_factory
        self._gateway = gateway
        self._settings = settings
        self._worker: StoryTaggingWorker | None = None
        self._supervisor = None

    def start(self, *, supervisor=None) -> None:
        """Start the background worker."""
        if supervisor is not None:
            self._supervisor = supervisor
        if self._worker is None or self._worker.is_stopped():
            self._worker = StoryTaggingWorker(
                session_factory=self._session_factory,
                gateway=self._gateway,
                settings=self._settings,
                supervisor=self._supervisor,
            )
            self._worker.start()

    def stop(self) -> None:
        """Stop the background worker."""
        if self._worker is not None:
            self._worker.stop()

    async def wait_stopped(self) -> None:
        if self._worker is not None:
            await self._worker.wait_stopped()

    async def _last_error(self, session, campaign_id):
        return await session.scalar(
            select(StoryTaggingTask.error)
            .where(
                StoryTaggingTask.campaign_id == campaign_id,
                StoryTaggingTask.error.is_not(None),
            )
            .order_by(StoryTaggingTask.updated_at.desc(), StoryTaggingTask.id.desc())
            .limit(1)
        )

    async def _next_run_at(self, session, campaign_id):
        return await session.scalar(
            select(func.min(StoryTaggingTask.scheduled_for)).where(
                StoryTaggingTask.campaign_id == campaign_id,
                StoryTaggingTask.status == self._queued_status(),
            )
        )

    @staticmethod
    def _queued_status():
        return StoryTaskStatus.QUEUED

    async def get_dashboard(self) -> StoryTaggingDashboard:
        """Calculate high-level dashboard metrics for story tagging."""
        async with self._session_factory() as session:
            totals = await story_receipt_totals(session, "tagging")
            campaign_count = (
                await session.scalar(select(func.count(StoryTaggingCampaign.id)))
            ) or 0
            active_count = (
                await session.scalar(
                    select(func.count(StoryTaggingCampaign.id)).where(
                        StoryTaggingCampaign.status == StoryCampaignStatus.ACTIVE
                    )
                )
            ) or 0

            total_tasks = (await session.scalar(select(func.count(StoryTaggingTask.id)))) or 0
            succeeded_tasks = (
                await session.scalar(
                    select(func.count(StoryTaggingTask.id)).where(
                        StoryTaggingTask.status == StoryTaskStatus.SUCCEEDED
                    )
                )
            ) or 0
            failed_tasks = (
                await session.scalar(
                    select(func.count(StoryTaggingTask.id)).where(
                        StoryTaggingTask.status == StoryTaskStatus.FAILED
                    )
                )
            ) or 0

            total_tagged = (
                await session.scalar(select(func.count(StoryTaggingMentionState.id)))
            ) or 0

            return StoryTaggingDashboard(
                campaign_count=int(campaign_count),
                active_campaign_count=int(active_count),
                total_tasks=int(total_tasks),
                succeeded_tasks=int(succeeded_tasks),
                failed_tasks=int(failed_tasks),
                total_tagged_users=int(total_tagged),
                simulated=getattr(self._settings, "dry_run", False),
                skipped_tasks=int(
                    await session.scalar(
                        select(func.count(StoryTaggingTask.id)).where(
                            StoryTaggingTask.status.in_(
                                [StoryTaskStatus.SKIPPED, StoryTaskStatus.CANCELLED]
                            ),
                        )
                    )
                    or 0
                ),
                live_stories=totals.get(False, (0, 0, 0))[0],
                simulated_stories=totals.get(True, (0, 0, 0))[0],
                unknown_stories=totals.get(None, (0, 0, 0))[0],
                live_tags=totals.get(False, (0, 0, 0))[2],
                simulated_tags=totals.get(True, (0, 0, 0))[2],
                unknown_tags=totals.get(None, (0, 0, 0))[2],
            )

    async def list_campaigns(
        self, limit: int = 50, offset: int = 0
    ) -> list[StoryTaggingCampaignView]:
        """Return a page of campaigns with live progress statistics."""
        views: list[StoryTaggingCampaignView] = []
        async with self._session_factory() as session:
            query = (
                select(StoryTaggingCampaign, SubscriberList.name.label("list_name"))
                .join(
                    SubscriberList,
                    SubscriberList.id == StoryTaggingCampaign.subscriber_list_id,
                )
                .order_by(StoryTaggingCampaign.created_at.desc())
                .limit(limit)
                .offset(offset)
            )
            rows = (await session.execute(query)).all()

            for campaign, list_name in rows:
                stats_query = select(
                    func.count(StoryTaggingTask.id).label("total"),
                    func.count(StoryTaggingTask.id)
                    .filter(StoryTaggingTask.status == StoryTaskStatus.SUCCEEDED)
                    .label("succeeded"),
                    func.count(StoryTaggingTask.id)
                    .filter(StoryTaggingTask.status == StoryTaskStatus.FAILED)
                    .label("failed"),
                ).where(StoryTaggingTask.campaign_id == campaign.id)
                stats = (await session.execute(stats_query)).one()

                tagged_count = (
                    await session.scalar(
                        select(func.count(StoryTaggingMentionState.id)).where(
                            StoryTaggingMentionState.campaign_id == campaign.id
                        )
                    )
                ) or 0

                last_url = await session.scalar(
                    select(StoryTaggingTask.story_url)
                    .where(
                        StoryTaggingTask.campaign_id == campaign.id,
                        StoryTaggingTask.status == StoryTaskStatus.SUCCEEDED,
                        StoryTaggingTask.story_url.is_not(None),
                    )
                    .order_by(StoryTaggingTask.finished_at.desc())
                    .limit(1)
                )

                views.append(
                    StoryTaggingCampaignView(
                        id=campaign.id,
                        name=campaign.name,
                        subscriber_list_id=campaign.subscriber_list_id,
                        subscriber_list_name=str(list_name),
                        media_path=campaign.media_path,
                        media_kind=campaign.media_kind,
                        media_name=campaign.media_name,
                        caption=campaign.caption,
                        tags_per_story=campaign.tags_per_story,
                        total_target_tags=campaign.total_target_tags,
                        daily_limit_per_account=campaign.daily_limit_per_account,
                        cooldown_seconds=campaign.cooldown_seconds,
                        status=campaign.status,
                        enabled=campaign.enabled,
                        created_at=campaign.created_at,
                        simulated=campaign.simulated,
                        last_error=await self._last_error(session, campaign.id),
                        next_run_at=await self._next_run_at(session, campaign.id),
                        skipped_tasks=int(
                            await session.scalar(
                                select(func.count(StoryTaggingTask.id)).where(
                                    StoryTaggingTask.campaign_id == campaign.id,
                                    StoryTaggingTask.status.in_(
                                        [StoryTaskStatus.SKIPPED, StoryTaskStatus.CANCELLED]
                                    ),
                                )
                            )
                            or 0
                        ),
                        total_tasks=int(stats.total or 0),
                        succeeded_tasks=int(stats.succeeded or 0),
                        failed_tasks=int(stats.failed or 0),
                        tagged_count=int(tagged_count),
                        last_story_url=last_url,
                        contact_cooldown_days=campaign.contact_cooldown_days,
                        segment=campaign.segment,
                    )
                )

        return views

    async def get_campaign(self, campaign_id: int) -> StoryTaggingCampaignView | None:
        """Fetch one campaign view by ID."""
        async with self._session_factory() as session:
            query = (
                select(StoryTaggingCampaign, SubscriberList.name.label("list_name"))
                .join(
                    SubscriberList,
                    SubscriberList.id == StoryTaggingCampaign.subscriber_list_id,
                )
                .where(StoryTaggingCampaign.id == campaign_id)
            )
            row = (await session.execute(query)).first()
            if row is None:
                return None
            campaign, list_name = row

            stats_query = select(
                func.count(StoryTaggingTask.id).label("total"),
                func.count(StoryTaggingTask.id)
                .filter(StoryTaggingTask.status == StoryTaskStatus.SUCCEEDED)
                .label("succeeded"),
                func.count(StoryTaggingTask.id)
                .filter(StoryTaggingTask.status == StoryTaskStatus.FAILED)
                .label("failed"),
            ).where(StoryTaggingTask.campaign_id == campaign.id)
            stats = (await session.execute(stats_query)).one()

            tagged_count = (
                await session.scalar(
                    select(func.count(StoryTaggingMentionState.id)).where(
                        StoryTaggingMentionState.campaign_id == campaign.id
                    )
                )
            ) or 0

            last_url = await session.scalar(
                select(StoryTaggingTask.story_url)
                .where(
                    StoryTaggingTask.campaign_id == campaign.id,
                    StoryTaggingTask.status == StoryTaskStatus.SUCCEEDED,
                    StoryTaggingTask.story_url.is_not(None),
                )
                .order_by(StoryTaggingTask.finished_at.desc())
                .limit(1)
            )

            return StoryTaggingCampaignView(
                id=campaign.id,
                name=campaign.name,
                subscriber_list_id=campaign.subscriber_list_id,
                subscriber_list_name=str(list_name),
                media_path=campaign.media_path,
                media_kind=campaign.media_kind,
                media_name=campaign.media_name,
                caption=campaign.caption,
                tags_per_story=campaign.tags_per_story,
                total_target_tags=campaign.total_target_tags,
                daily_limit_per_account=campaign.daily_limit_per_account,
                cooldown_seconds=campaign.cooldown_seconds,
                status=campaign.status,
                enabled=campaign.enabled,
                created_at=campaign.created_at,
                simulated=campaign.simulated,
                last_error=await self._last_error(session, campaign.id),
                next_run_at=await self._next_run_at(session, campaign.id),
                skipped_tasks=int(
                    await session.scalar(
                        select(func.count(StoryTaggingTask.id)).where(
                            StoryTaggingTask.campaign_id == campaign.id,
                            StoryTaggingTask.status.in_(
                                [StoryTaskStatus.SKIPPED, StoryTaskStatus.CANCELLED]
                            ),
                        )
                    )
                    or 0
                ),
                total_tasks=int(stats.total or 0),
                succeeded_tasks=int(stats.succeeded or 0),
                failed_tasks=int(stats.failed or 0),
                tagged_count=int(tagged_count),
                last_story_url=last_url,
                contact_cooldown_days=campaign.contact_cooldown_days,
                segment=campaign.segment,
            )

    async def list_available_accounts(self):
        async with self._session_factory() as session:
            try:
                return await story_accounts(session, None, self._settings)
            except ValueError:
                return []

    async def list_results(self, campaign_id, page=0):
        return await list_story_results(self._session_factory, "tagging", campaign_id, page)

    async def list_accounts_for_campaign(self, campaign_id):
        async with self._session_factory() as session:
            rows = await session.execute(
                select(StoryTaggingAccount, Account)
                .join(Account, Account.id == StoryTaggingAccount.account_id)
                .where(StoryTaggingAccount.campaign_id == campaign_id).order_by(Account.id)
            )
            return [{
                "id": account.id, "label": account.label, "enabled": link.enabled,
                "reason": story_sender_unavailable(account, self._settings),
                "premium": account.is_premium,
                "stories_today": link.stories_today if (
                    link.last_story_at and ensure_utc(link.last_story_at).date() == utc_now().date()
                ) else 0,
            } for link, account in rows]

    async def toggle_campaign_account(self, campaign_id, account_id):
        async with self._session_factory() as session:
            await lock_story_queue(session)
            link = await session.scalar(select(StoryTaggingAccount).where(
                StoryTaggingAccount.campaign_id == campaign_id,
                StoryTaggingAccount.account_id == account_id,
            ))
            if link is None:
                raise ValueError("Аккаунт не входит в выбранный состав заказа")
            if not link.enabled:
                account = await session.get(Account, account_id)
                if account is None or story_sender_unavailable(account, self._settings):
                    raise ValueError("Сначала восстановите доступность выбранного аккаунта")
            link.enabled = not link.enabled
            if link.enabled:
                await session.execute(update(StoryTaggingTask).where(
                    StoryTaggingTask.campaign_id == campaign_id,
                    StoryTaggingTask.status == StoryTaskStatus.QUEUED,
                ).values(scheduled_for=utc_now()))
            await session.commit()
            return link.enabled

    async def create_campaign(
        self,
        *,
        name: str,
        subscriber_list_id: int,
        media_path: str,
        media_kind: str = "photo",
        media_name: str | None = None,
        media_size: int | None = None,
        caption: str = "",
        tags_per_story: int = 5,
        total_target_tags: int = 50,
        daily_limit_per_account: int = 3,
        cooldown_seconds: int = 180,
        account_ids: list[int] | None = None,
        auto_start: bool = True,
        request_key: str | None = None,
        contact_cooldown_days: int = 7,
        segment: SubscriberSegment = SubscriberSegment.ALL,
    ) -> StoryTaggingCampaignView:
        """Create a new story tagging campaign and pre-generate tasks from subscriber list."""
        if not (1 <= tags_per_story <= 50):
            raise ValueError("tags_per_story must be between 1 and 50")
        if not (1 <= total_target_tags <= 1_000_000):
            raise ValueError("total_target_tags must be between 1 and 1,000,000")

        if auto_start and not self._settings.worker_enabled:
            raise ValueError("Фоновые отправки выключены. Включите worker перед запуском кампании.")
        name = validate_story_name(name)
        segment = SubscriberSegment(segment)
        if not 0 <= contact_cooldown_days <= 3650:
            raise ValueError("Защита повторных отметок должна быть от 0 до 3650 дней")
        signature = story_request_signature({
            "name": name, "list": subscriber_list_id, "media": media_path,
            "kind": media_kind, "caption": caption, "tags": tags_per_story,
            "target": total_target_tags, "daily": daily_limit_per_account,
            "delay": cooldown_seconds, "accounts": sorted(set(account_ids))
            if account_ids is not None else None, "simulated": self._settings.dry_run,
            "contact_cooldown_days": contact_cooldown_days,
            "segment": segment.value,
        })
        if not 1 <= daily_limit_per_account <= 1000 or not 0 <= cooldown_seconds <= 86400:
            raise ValueError("Лимит должен быть 1–1000, пауза — 0–86400 секунд")
        if media_kind not in {"photo", "video"}:
            raise ValueError("Для истории поддерживаются только фото и видео")
        if not self._settings.dry_run:
            path = resolve_media_path(self._settings, media_path)
            if not 0 < path.stat().st_size <= 30 * 1024 * 1024:
                raise ValueError("Медиа истории должно быть не больше 30 МБ и не пустым")
            if media_kind == "video":
                await asyncio.to_thread(story_video_attributes, str(path))
            else:
                await asyncio.to_thread(lambda: prepare_story_photo(path.read_bytes()))
        async with self._session_factory() as session:
            await lock_story_queue(session)
            existing = await existing_story_request(
                session, StoryTaggingCampaign, request_key, signature
            )
            if existing is not None:
                await session.rollback()
                if auto_start:
                    self.start()
                return await self.get_campaign(existing)
            # Check duplicate name
            existing = await session.scalar(
                select(StoryTaggingCampaign.id).where(StoryTaggingCampaign.name == name)
            )
            if existing is not None:
                raise ValueError(f"Кампания с названием '{name}' уже существует")

            # Check subscriber list
            sub_list = await session.scalar(
                select(SubscriberList).where(SubscriberList.id == subscriber_list_id)
            )
            if sub_list is None or sub_list.status != SubscriberListStatus.READY:
                raise ValueError("Выбранная база подписчиков не найдена или ещё не готова")

            # Create campaign
            campaign = StoryTaggingCampaign(
                name=name,
                request_key=request_key,
                request_signature=signature if request_key else None,
                subscriber_list_id=subscriber_list_id,
                segment=segment,
                media_path=media_path,
                media_kind=media_kind,
                media_name=media_name,
                media_size=media_size,
                caption=caption,
                tags_per_story=tags_per_story,
                total_target_tags=total_target_tags,
                daily_limit_per_account=daily_limit_per_account,
                cooldown_seconds=cooldown_seconds,
                contact_cooldown_days=contact_cooldown_days,
                status=StoryCampaignStatus.ACTIVE,
                enabled=True,
                simulated=self._settings.dry_run,
            )
            session.add(campaign)
            await session.flush()

            accounts = await story_accounts(session, account_ids, self._settings)

            for acc in accounts:
                session.add(
                    StoryTaggingAccount(
                        campaign_id=campaign.id,
                        account_id=acc.id,
                        stories_today=0,
                        enabled=True,
                    )
                )

            # Query untagged subscribers with usernames from the selected list
            # Filter out blacklisted users and honour the selected audience segment
            filters = [
                SubscriberListMember.subscriber_list_id == subscriber_list_id,
                Subscriber.username.is_not(None),
                Subscriber.username != "",
                Subscriber.do_not_contact.is_(False),
                ~subscriber_blacklisted_condition(),
                ~Subscriber.id.in_(recent_story_mentions(
                    self._settings.dry_run, contact_cooldown_days
                )),
            ]
            if segment == SubscriberSegment.PREMIUM:
                filters.append(Subscriber.is_premium.is_(True))
            elif segment == SubscriberSegment.NON_PREMIUM:
                filters.append(Subscriber.is_premium.is_(False))
            sub_query = (
                select(Subscriber.id, Subscriber.username)
                .join(
                    SubscriberListMember,
                    SubscriberListMember.subscriber_id == Subscriber.id,
                )
                .where(*filters)
                .order_by(SubscriberListMember.subscriber_id.asc())
                .limit(total_target_tags)
            )
            subscribers_to_tag = (await session.execute(sub_query)).all()

            if not subscribers_to_tag:
                raise ValueError(
                    "В выбранной базе не найдено доступных подписчиков с юзернеймами для отметки"
                )

            # Pack by UTF-16 length as well as count. No recipient is silently
            # removed when an ordinary account has a shorter caption limit.
            caption_limit = 2048 if all(a.is_premium for a in accounts) else 200
            if utf16_length(caption) > caption_limit - 34:
                raise ValueError(
                    f"Сократите подпись до {caption_limit - 34} символов: нужно место для отметок"
                )
            chunks = pack_story_mentions(subscribers_to_tag, caption, tags_per_story, caption_limit)
            now = utc_now()
            await insert_story_tasks(session, StoryTaggingTask, (
                {"campaign_id": campaign.id,
                 "tagged_subscriber_ids_json": json.dumps([row[0] for row in chunk]),
                 "tagged_usernames_json": json.dumps([row[1] for row in chunk]),
                 "status": StoryTaskStatus.QUEUED,
                 "scheduled_for": now + timedelta(seconds=i * cooldown_seconds)}
                for i, chunk in enumerate(chunks)
            ))
            campaign.total_target_tags = sum(len(chunk) for chunk in chunks)
            session.add(AuditEvent(
                actor="control-bot", event_type="story_tagging_created",
                entity_type="story_tagging_campaign", entity_id=str(campaign.id),
                details_json=json.dumps({
                    "account_ids": [account.id for account in accounts],
                    "target": campaign.total_target_tags, "tasks": len(chunks),
                    "simulated": campaign.simulated,
                }),
            ))

            await session.commit()

        # Ensure worker is running if requested
        if auto_start:
            self.start()

        view = await self.get_campaign(campaign.id)
        if view is None:
            raise RuntimeError("Не удалось загрузить созданную кампанию")
        return view

    async def pause_campaign(self, campaign_id: int) -> bool:
        """Pause an active campaign."""
        async with self._session_factory() as session:
            res = await session.execute(
                update(StoryTaggingCampaign)
                .where(
                    StoryTaggingCampaign.id == campaign_id,
                    StoryTaggingCampaign.status == StoryCampaignStatus.ACTIVE,
                )
                .values(status=StoryCampaignStatus.PAUSED)
            )
            await session.commit()
            return bool(res.rowcount > 0)

    async def resume_campaign(self, campaign_id: int, auto_start: bool = True) -> bool:
        """Resume a paused campaign."""
        if auto_start and not self._settings.worker_enabled:
            return False
        async with self._session_factory() as session:
            res = await session.execute(
                update(StoryTaggingCampaign)
                .where(
                    StoryTaggingCampaign.id == campaign_id,
                    StoryTaggingCampaign.simulated == self._settings.dry_run,
                    StoryTaggingCampaign.status == StoryCampaignStatus.PAUSED,
                )
                .values(status=StoryCampaignStatus.ACTIVE)
            )
            if res.rowcount > 0:
                await session.execute(
                    update(StoryTaggingTask)
                    .where(
                        StoryTaggingTask.campaign_id == campaign_id,
                        StoryTaggingTask.status == self._queued_status(),
                    )
                    .values(scheduled_for=utc_now())
                )
            await session.commit()
            if res.rowcount > 0:
                if auto_start:
                    self.start()
                return True
            return False

    async def delete_campaign(self, campaign_id: int) -> bool:
        """Delete a campaign and all associated tasks."""
        async with self._session_factory() as session:
            await lock_story_queue(session)
            if await session.scalar(
                select(StoryTaggingTask.id)
                .where(
                    StoryTaggingTask.campaign_id == campaign_id,
                    StoryTaggingTask.status == StoryTaskStatus.RUNNING,
                )
                .limit(1)
            ):
                raise ValueError(
                    "Сначала приостановите кампанию и дождитесь окончания текущей публикации"
                )
            campaign = await session.scalar(
                select(StoryTaggingCampaign).where(StoryTaggingCampaign.id == campaign_id)
            )
            if campaign is None:
                return False
            await session.delete(campaign)
            await session.commit()
            return True


class StoryTaggingWorker(StoryWorker):
    """Durable story publication queue."""

    def __init__(self, session_factory, gateway, settings, *, supervisor=None):
        super().__init__(session_factory, gateway, settings, supervisor=supervisor)
