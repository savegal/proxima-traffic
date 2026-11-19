"""Durable execution shared by story publication and viewing queues."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import random
from datetime import timedelta
from itertools import islice
from uuid import uuid4

from sqlalchemy import Integer, case, false, func, or_, select, text, true, update
from sqlalchemy.dialects.sqlite import insert
from sqlalchemy.exc import OperationalError

from proxima_traffic.account_state import session_fingerprint
from proxima_traffic.blacklist_import import subscriber_blacklisted_condition
from proxima_traffic.db import is_transient_sqlite_lock
from proxima_traffic.direct_actions import account_has_spambot_restriction
from proxima_traffic.gateways import (
    DirectRecipient,
    GatewayError,
    PermanentGatewayError,
    StoryDelivery,
    StoryViewResult,
    TemporaryGatewayError,
)
from proxima_traffic.models import (
    Account,
    AccountStatus,
    ProxyAssignment,
    ProxyEndpoint,
    ProxyStatus,
    StoryCampaignStatus,
    StoryExecutionReceipt,
    StoryTaggingAccount,
    StoryTaggingCampaign,
    StoryTaggingMentionState,
    StoryTaggingTask,
    StoryTaskStatus,
    StoryViewerAccount,
    StoryViewerCampaign,
    StoryViewerCampaignStatus,
    StoryViewerRecord,
    StoryViewerTask,
    StoryViewerTaskStatus,
    Subscriber,
    SubscriberListMember,
    ensure_utc,
    utc_now,
)
from proxima_traffic.story_content import STORY_REACTIONS
from proxima_traffic.worker_supervision import WorkerIterationReporter, WorkerSupervisor

logger = logging.getLogger(__name__)
CONTENTION_CODES = frozenset({"account_busy", "account_operation_busy", "account_pacing"})
ACCOUNT_CODES = frozenset(
    {
        "account_dead",
        "account_unauthorized",
        "account_unresolvable",
        "account_identity_mismatch",
        "account_restricted",
        "session_unavailable",
        "premium_required",
        "story_mentions_require_premium",
    }
)
WAIT_CODES = frozenset({
    "flood_wait", "story_daily_limit_reached", "story_slots_full", "account_restricted",
    "story_weekly_limit_reached", "story_monthly_limit_reached",
})
GLOBAL_WAIT_CODES = frozenset({"flood_wait", "account_restricted"})


def release_story_task(task) -> None:
    task.lease_owner = task.lease_token = task.lease_until = None


async def lock_story_queue(session) -> None:
    # SQLite is the project's supported store. Lock BEFORE selecting candidates:
    # ORM assignment followed by commit is not an atomic lease acquisition.
    await session.execute(text("BEGIN IMMEDIATE"))


def story_sender_unavailable(account, settings):
    if account.status != AccountStatus.ACTIVE or account.operator_paused:
        return "аккаунт выключен или приостановлен"
    if not settings.dry_run:
        if not account.ownership_confirmed:
            return "владение аккаунтом не подтверждено"
        if not account.authorized or not account.session_encrypted:
            return "нет действующей авторизованной сессии"
        if account.api_id is None or not account.api_hash_encrypted:
            return "не сохранены API-реквизиты сессии"
        if account_has_spambot_restriction(account):
            return "аккаунт ограничен по данным @SpamBot"
    return None


async def story_accounts(session, account_ids, settings=None):
    query = select(Account).where(
        Account.status == AccountStatus.ACTIVE, Account.operator_paused.is_(False)
    )
    if account_ids is not None:
        if not account_ids:
            raise ValueError("Выберите хотя бы один активный аккаунт")
        query = query.where(Account.id.in_(set(account_ids)))
    accounts = list((await session.scalars(query.order_by(Account.id))).all())
    if not accounts or (account_ids is not None and len(accounts) != len(set(account_ids))):
        raise ValueError("Выбранные аккаунты недоступны или приостановлены")
    if settings is not None:
        valid = [a for a in accounts if story_sender_unavailable(a, settings) is None]
        if not valid or (account_ids is not None and len(valid) != len(accounts)):
            raise ValueError(
                "У выбранных аккаунтов нет подтверждённого владения или рабочей сессии"
            )
        accounts = valid
    return accounts


def validate_story_name(name: str) -> str:
    name = name.strip()
    if not 2 <= len(name) <= 100 or any(ord(c) < 32 for c in name):
        raise ValueError("Название должно содержать 2–100 символов без переводов строк")
    return name


def story_request_signature(parameters):
    return hashlib.sha256(json.dumps(
        parameters, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode()).hexdigest()


async def existing_story_request(session, Campaign, request_key, signature):
    if request_key is None:
        return None
    if not 1 <= len(request_key) <= 100:
        raise ValueError("Некорректный ключ подтверждения заказа")
    existing = await session.scalar(select(Campaign).where(Campaign.request_key == request_key))
    if existing is not None:
        if existing.request_signature != signature:
            raise ValueError("Ключ подтверждения уже использован для других параметров")
        return existing.id
    return None


async def insert_story_tasks(session, Task, rows):
    # Python ORM instances for one million recipients can exhaust a laptop's
    # memory. Keep inserts below even SQLite's conservative bind limit.
    iterator = iter(rows)
    while batch := list(islice(iterator, 50)):
        await session.execute(insert(Task).values(batch))


def recent_story_mentions(simulated, cooldown_days):
    """Global recipient protection for mentions; uncertain requests get at least one day."""
    ids = func.json_each(case(
        (StoryExecutionReceipt.confirmed_units > 0,
         StoryExecutionReceipt.tagged_subscriber_ids_json),
        else_=StoryExecutionReceipt.requested_subscriber_ids_json,
    )).table_valued("value").alias("recent_story_mentions")
    telegram_json = case(
        (StoryExecutionReceipt.confirmed_units > 0,
         StoryExecutionReceipt.tagged_telegram_user_ids_json),
        else_=StoryExecutionReceipt.requested_telegram_user_ids_json,
    )
    telegram_ids = func.json_each(telegram_json).table_valued("value").alias(
        "recent_story_telegram_ids"
    )
    now = utc_now()
    recent = or_(
        (StoryExecutionReceipt.confirmed_units > 0)
        & (StoryExecutionReceipt.created_at > now - timedelta(days=cooldown_days))
        & (cooldown_days > 0),
        (StoryExecutionReceipt.confirmed_units == 0)
        & (StoryExecutionReceipt.quota_units > 0)
        & (StoryExecutionReceipt.created_at > now - timedelta(days=max(1, cooldown_days))),
    )
    conditions = (
        StoryExecutionReceipt.kind == "tagging", recent,
        or_(StoryExecutionReceipt.simulated == simulated,
            StoryExecutionReceipt.simulated.is_(None)),
    )
    local = select(ids.c.value.cast(Integer)).select_from(StoryExecutionReceipt).join(
        ids, true()
    ).where(*conditions, func.json_array_length(telegram_json) == 0)
    stable = select(Subscriber.id).select_from(StoryExecutionReceipt).join(
        telegram_ids, true()
    ).join(Subscriber, Subscriber.telegram_user_id == telegram_ids.c.value.cast(Integer)).where(
        *conditions
    )
    return local.union(stable)


def story_receipt_sender(account):
    """An imported account can get a new local ID but retain its Telegram identity."""
    telegram_id = account.telegram_user_id
    return or_(
        StoryExecutionReceipt.account_id == account.id,
        StoryExecutionReceipt.sender_telegram_user_id == telegram_id
        if telegram_id is not None and telegram_id > 0 else false(),
    )


class StoryWorker:
    """Short serialized claims, renewable leases and fenced outcome writes."""

    def __init__(
        self, session_factory, gateway, settings, *,
        viewing=False, concurrency=1, supervisor: WorkerSupervisor | None = None,
    ):
        self._session_factory = session_factory
        self._gateway = gateway
        self._settings = settings
        self._viewing = viewing
        self._concurrency = max(1, min(8, int(concurrency)))
        self._worker_id = f"stories-{uuid4().hex[:12]}"
        self._stop_event = asyncio.Event()
        self._tasks = []
        self._supervisor = supervisor or WorkerSupervisor()
        self.Task = StoryViewerTask if viewing else StoryTaggingTask
        self.Campaign = StoryViewerCampaign if viewing else StoryTaggingCampaign
        self.Link = StoryViewerAccount if viewing else StoryTaggingAccount
        self.Status = StoryViewerTaskStatus if viewing else StoryTaskStatus
        self.CampaignStatus = StoryViewerCampaignStatus if viewing else StoryCampaignStatus

    @property
    def kind(self):
        return "viewer" if self._viewing else "tagging"

    def _receipt_key(self, task):
        return f"{self.kind}:{task.id}:{ensure_utc(task.created_at).isoformat()}"

    def start(self):
        if not self._settings.worker_enabled:
            return
        if self.is_stopped():
            self._stop_event.clear()
            name = "story-viewer" if self._viewing else "story-tagging"
            self._tasks = [
                self._supervisor.start(f"{name}-{index + 1}", self._run_loop)
                for index in range(self._concurrency)
            ]

    def stop(self):
        self._stop_event.set()
        for task in self._tasks:
            task.cancel()

    async def wait_stopped(self):
        await asyncio.gather(*self._tasks, return_exceptions=True)

    def is_stopped(self):
        return not self._tasks or all(task.done() for task in self._tasks)

    async def _run_loop(self, reporter: WorkerIterationReporter | None = None):
        while not self._stop_event.is_set():
            try:
                processed = await self._process_next_task()
                if reporter is not None:
                    await reporter()
                if not processed:
                    await asyncio.sleep(3)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if isinstance(exc, OperationalError) and is_transient_sqlite_lock(exc):
                    logger.warning("Story queue waits for a busy SQLite writer")
                else:
                    logger.exception("Story queue iteration failed")
                    if reporter is not None:
                        await reporter(exc)
                await asyncio.sleep(3)

    def _completed_campaign(self):
        pending = (
            select(self.Task.id)
            .where(
                self.Task.campaign_id == self.Campaign.id,
                self.Task.status.in_([self.Status.QUEUED, self.Status.RUNNING]),
            )
            .exists()
        )
        return (self.Campaign.status == self.CampaignStatus.ACTIVE) & ~pending

    def _expired_task(self, now):
        return (self.Task.status == self.Status.RUNNING) & or_(
            self.Task.lease_until.is_(None), self.Task.lease_until <= now,
        )

    def _due_tasks(self, now):
        return (
            select(self.Task, self.Campaign)
            .join(self.Campaign, self.Campaign.id == self.Task.campaign_id)
            .where(
                self.Task.status == self.Status.QUEUED,
                self.Task.scheduled_for <= now,
                self.Campaign.status == self.CampaignStatus.ACTIVE,
                self.Campaign.enabled.is_(True),
            )
        )

    async def _complete(self, session):
        await session.execute(
            update(self.Campaign)
            .where(self._completed_campaign())
            .values(status=self.CampaignStatus.COMPLETED)
        )

    async def _claim(self):
        if not self._settings.worker_enabled:
            return None
        now = utc_now()
        async with self._session_factory() as session:
            has_work = await session.scalar(select(or_(
                self._due_tasks(now).exists(),
                select(self.Task.id).where(self._expired_task(now)).exists(),
                select(self.Campaign.id).where(self._completed_campaign()).exists(),
            )))
            if not has_work:
                return None
        async with self._session_factory() as session:
            await lock_story_queue(session)
            now = utc_now()
            await session.execute(
                update(self.Task).where(
                    self._expired_task(now),
                    self.Task.dispatch_started_at.is_(None),
                    self.Task.attempt_count < self.Task.max_attempts,
                ).values(
                    status=self.Status.QUEUED, scheduled_for=now,
                    lease_owner=None, lease_token=None, lease_until=None,
                    error_code="lease_recovered",
                    error="Подготовка прервана до обращения к Telegram",
                )
            )
            # An expired execution may already have reached Telegram. Never
            # automatically publish or react again after losing that evidence.
            await session.execute(
                update(self.Task)
                .where(self._expired_task(now))
                .values(
                    status=self.Status.FAILED,
                    error_code=case(
                        (self.Task.dispatch_started_at.is_not(None), "delivery_unconfirmed"),
                        else_="preparation_attempts_exhausted",
                    ),
                    error="Процесс прерван; результат Telegram неизвестен. Автоповтор отключён.",
                    finished_at=now,
                    lease_owner=None,
                    lease_token=None,
                    lease_until=None,
                )
            )
            await self._complete(session)
            candidates = (
                await session.execute(
                    self._due_tasks(now)
                    .order_by(self.Task.scheduled_for, self.Task.id)
                    .limit(32)
                )
            ).all()
            deferred = set()
            for task, campaign in candidates:
                if campaign.id in deferred:
                    continue
                if campaign.simulated != self._settings.dry_run:
                    campaign.status = self.CampaignStatus.PAUSED
                    task.error_code = "execution_mode_changed"
                    task.error = "Режим работы изменён; создайте кампанию в текущем режиме"
                    deferred.add(campaign.id)
                    continue
                links = (
                    await session.execute(
                        select(self.Link, Account)
                        .join(
                            Account,
                            Account.id == self.Link.account_id,
                        )
                        .where(
                            self.Link.campaign_id == campaign.id,
                            self.Link.enabled.is_(True),
                            Account.status == AccountStatus.ACTIVE,
                            Account.operator_paused.is_(False),
                        )
                        .order_by(self.Link.id)
                    )
                ).all()
                links = [
                    (link, account) for link, account in links
                    if story_sender_unavailable(account, self._settings) is None
                ]
                if links and not self._settings.dry_run and self._settings.account_require_proxy:
                    assignment_keys = tuple(f"account:{account.id}" for _, account in links)
                    healthy_keys = set(
                        await session.scalars(
                            select(ProxyAssignment.assignment_key)
                            .join(ProxyEndpoint, ProxyEndpoint.id == ProxyAssignment.proxy_id)
                            .where(
                                ProxyAssignment.assignment_key.in_(assignment_keys),
                                ProxyEndpoint.enabled.is_(True),
                                ProxyEndpoint.status == ProxyStatus.HEALTHY,
                            )
                        )
                    )
                    links = [
                        (link, account)
                        for link, account in links
                        if f"account:{account.id}" in healthy_keys
                    ]
                if not links:
                    campaign.status = self.CampaignStatus.PAUSED
                    task.error_code = "no_available_accounts"
                    task.error = (
                        "Нет доступных аккаунтов с подтверждённым владением, рабочей сессией, "
                        "прокси и без ограничений @SpamBot. Проверьте аккаунты и возобновите заказ."
                    )
                    deferred.add(campaign.id)
                    continue
                eligible = []
                ready_times = []
                for link, account in links:
                    last = ensure_utc(link.last_view_at if self._viewing else link.last_story_at)
                    if last and last.date() < now.date():
                        if self._viewing:
                            link.views_today = link.reactions_today = 0
                        else:
                            link.stories_today = 0
                    count = link.views_today if self._viewing else link.stories_today
                    # Limits are per sender across campaigns, including earlier
                    # campaigns that the operator has paused.
                    counter = self.Link.views_today if self._viewing else self.Link.stories_today
                    last_column = (
                        self.Link.last_view_at if self._viewing else self.Link.last_story_at
                    )
                    daily = await session.scalar(
                        select(func.coalesce(func.sum(counter), 0))
                        .join(
                            self.Campaign,
                            self.Campaign.id == self.Link.campaign_id,
                        )
                        .where(
                            self.Link.account_id == account.id,
                            self.Campaign.simulated == campaign.simulated,
                            last_column >= now.replace(hour=0, minute=0, second=0, microsecond=0),
                        )
                    )
                    receipt_daily = await session.scalar(
                        select(func.coalesce(func.sum(StoryExecutionReceipt.quota_units), 0))
                        .where(
                            StoryExecutionReceipt.kind == self.kind,
                            story_receipt_sender(account),
                            or_(
                                StoryExecutionReceipt.simulated == campaign.simulated,
                                StoryExecutionReceipt.simulated.is_(None),
                            ),
                            StoryExecutionReceipt.created_at >= now.replace(
                                hour=0, minute=0, second=0, microsecond=0
                            ),
                        )
                    )
                    daily = max(int(daily or 0), int(receipt_daily or 0))
                    ready_at = now
                    if max(count, daily or 0) >= campaign.daily_limit_per_account:
                        ready_at = now.replace(hour=0, minute=0, second=0, microsecond=0)
                        ready_at += timedelta(days=1)
                    cooldown = ensure_utc(account.cooldown_until)
                    next_action = ensure_utc(
                        await session.scalar(
                            select(
                                func.max(self.Link.next_action_at),
                            )
                            .join(self.Campaign, self.Campaign.id == self.Link.campaign_id)
                            .where(
                                self.Link.account_id == account.id,
                                self.Campaign.simulated == campaign.simulated,
                            )
                        )
                    )
                    receipt_next = ensure_utc(await session.scalar(
                        select(func.max(StoryExecutionReceipt.next_action_at)).where(
                            story_receipt_sender(account),
                            StoryExecutionReceipt.kind == self.kind,
                            StoryExecutionReceipt.simulated == campaign.simulated,
                        )
                    ))
                    next_action = max(next_action or now, receipt_next or now)
                    send_reservation = ensure_utc(account.send_reservation_until)
                    ready_at = max(
                        ready_at,
                        cooldown or now,
                        next_action or now,
                        send_reservation or now,
                    )
                    ready_times.append(ready_at)
                    if ready_at > now:
                        continue
                    busy = False
                    for table, status in (
                        (StoryTaggingTask, StoryTaskStatus),
                        (StoryViewerTask, StoryViewerTaskStatus),
                    ):
                        if await session.scalar(
                            select(table.id)
                            .where(
                                table.account_id == account.id,
                                table.status == status.RUNNING,
                            )
                            .limit(1)
                        ):
                            busy = True
                            break
                    if not busy:
                        eligible.append((count, link.id, link, account, int(daily or 0)))
                if not eligible:
                    next_check = max(min(ready_times), now + timedelta(seconds=10))
                    # A long Telegram wait belongs to the sender/campaign, not
                    # thousands of repeated ten-second recipient retries.
                    await session.execute(
                        update(self.Task)
                        .where(
                            self.Task.campaign_id == campaign.id,
                            self.Task.status == self.Status.QUEUED,
                            self.Task.scheduled_for <= now,
                        )
                        .values(scheduled_for=next_check)
                        .execution_options(synchronize_session=False)
                    )
                    deferred.add(campaign.id)
                    continue
                _, _, link, account, daily = min(eligible, key=lambda row: row[:2])
                task.status = self.Status.RUNNING
                task.lease_owner = self._worker_id
                task.lease_token = uuid4().hex
                task.lease_until = now + timedelta(seconds=240)
                task.account_id = account.id
                task.started_at = now
                task.finished_at = None
                task.dispatch_started_at = None
                task.error = task.error_code = None
                task.attempt_count += 1
                await session.commit()
                return task, campaign, link, account, daily
            await session.commit()
        return None

    async def _heartbeat(self, task_id, token):
        while True:
            await asyncio.sleep(30)
            async with self._session_factory() as session:
                result = await session.execute(
                    update(self.Task)
                    .where(
                        self.Task.id == task_id,
                        self.Task.lease_token == token,
                        self.Task.status == self.Status.RUNNING,
                    )
                    .values(lease_until=utc_now() + timedelta(seconds=240))
                )
                await session.commit()
                if not result.rowcount:
                    return

    async def _audience(self, session, campaign, ids):
        repeat_guard = (
            ~Subscriber.id.in_(recent_story_mentions(
                campaign.simulated, campaign.contact_cooldown_days
            )) if not self._viewing else true()
        )
        return list(
            (
                await session.scalars(
                    select(Subscriber)
                    .join(
                        SubscriberListMember,
                        SubscriberListMember.subscriber_id == Subscriber.id,
                    )
                    .where(
                        Subscriber.id.in_(ids),
                        SubscriberListMember.subscriber_list_id == campaign.subscriber_list_id,
                        Subscriber.do_not_contact.is_(False),
                        ~subscriber_blacklisted_condition(),
                        repeat_guard,
                    )
                    .order_by(Subscriber.id)
                )
            ).all()
        )

    async def _execute(self, task, campaign, link, account, daily):
        if not self._settings.worker_enabled:
            raise TemporaryGatewayError("Фоновые отправки выключены", code="dispatch_cancelled")
        async with self._session_factory() as session:
            ids = (
                [task.subscriber_id]
                if self._viewing
                else json.loads(task.tagged_subscriber_ids_json)
            )
            subscribers = await self._audience(session, campaign, ids)
            # Recheck pause/delete/account toggles immediately before dispatch.
            current = await session.get(self.Campaign, campaign.id)
            current_task = await session.get(self.Task, task.id)
            sender = await session.get(Account, account.id)
            assignment = await session.get(self.Link, link.id)
            if (
                not current_task
                or current_task.status != self.Status.RUNNING
                or current_task.lease_token != task.lease_token
                or ensure_utc(current_task.lease_until) is None
                or ensure_utc(current_task.lease_until) <= utc_now()
                or not current
                or current.status != self.CampaignStatus.ACTIVE
                or not current.enabled
                or not assignment
                or not assignment.enabled
                or not sender
                or sender.status != AccountStatus.ACTIVE
                or sender.operator_paused
                or story_sender_unavailable(sender, self._settings) is not None
            ):
                raise TemporaryGatewayError("Запуск отменён до отправки", code="dispatch_cancelled")
            cooldown = ensure_utc(sender.cooldown_until)
            if cooldown and cooldown > utc_now():
                raise TemporaryGatewayError(
                    "Аккаунт на паузе",
                    code="account_pacing",
                    retry_after=max(1, int((cooldown - utc_now()).total_seconds())),
                )
            if not subscribers:
                raise PermanentGatewayError(
                    "Получатель исключён из базы или стоп-листом", code="recipient_excluded"
                )
            if self._viewing:
                sub = subscribers[0]
                excluded = tuple(
                    (
                        await session.scalars(
                            select(StoryViewerRecord.story_id)
                            .join(StoryViewerCampaign,
                                  StoryViewerCampaign.id == StoryViewerRecord.campaign_id)
                            .where(
                                StoryViewerRecord.account_id == account.id,
                                StoryViewerRecord.subscriber_id == sub.id,
                                or_(
                                    StoryViewerCampaign.simulated == campaign.simulated,
                                    StoryViewerCampaign.simulated.is_(None),
                                ),
                            )
                        )
                    ).all()
                )
                receipt_ids = await session.scalars(
                    select(StoryExecutionReceipt.story_ids_json).where(
                        StoryExecutionReceipt.kind == "viewer",
                        story_receipt_sender(account),
                        or_(StoryExecutionReceipt.subscriber_id == sub.id,
                            StoryExecutionReceipt.telegram_user_id == sub.telegram_user_id),
                        or_(
                            StoryExecutionReceipt.simulated == campaign.simulated,
                            StoryExecutionReceipt.simulated.is_(None),
                        ),
                    )
                )
                excluded = tuple(sorted(set(excluded).union(
                    story_id for raw in receipt_ids for story_id in json.loads(raw)
                )))
                recipient = DirectRecipient(
                    telegram_user_id=sub.telegram_user_id, username=sub.username
                )
            else:
                subscribers = [s for s in subscribers if s.username]
                if not subscribers:
                    raise PermanentGatewayError(
                        "Нет пользователей с username", code="recipient_excluded"
                    )

        async def before_send():
            await self._before_dispatch(
                task, campaign, link, account, [s.id for s in subscribers],
                reserve_units=(
                    max(1, campaign.daily_limit_per_account - daily) if self._viewing else 1
                ),
            )

        if self._viewing:
            return await self._gateway.view_peer_stories(
                account=account,
                recipient=recipient,
                send_reaction=campaign.send_reaction,
                reaction_emoji=campaign.reaction_emoji,
                excluded_story_ids=excluded,
                max_stories=max(1, campaign.daily_limit_per_account - daily),
                before_send=before_send,
            ), subscribers
        return await self._gateway.publish_story(
            account=account,
            media_path=campaign.media_path,
            media_kind=campaign.media_kind,
            caption=campaign.caption,
            tagged_subscribers=subscribers,
            idempotency_key=f"story:{campaign.created_at.isoformat()}:{task.id}",
            before_send=before_send,
        ), subscribers

    async def _before_dispatch(
        self, claimed, campaign, link, account, subscriber_ids, *, reserve_units=1
    ):
        """Recheck ownership and operator changes after uploads/resolution, before each RPC."""
        async with self._session_factory() as session:
            await lock_story_queue(session)
            task = await session.get(self.Task, claimed.id)
            current = await session.get(self.Campaign, campaign.id)
            assignment = await session.get(self.Link, link.id)
            sender = await session.get(Account, account.id)
            now = utc_now()
            if (
                not task
                or task.status != self.Status.RUNNING
                or task.lease_token != claimed.lease_token
                or task.account_id != account.id
                or ensure_utc(task.lease_until) is None
                or ensure_utc(task.lease_until) <= now
                or not current
                or current.status != self.CampaignStatus.ACTIVE
                or not current.enabled
                or not assignment
                or not assignment.enabled
                or not sender
                or sender.status != AccountStatus.ACTIVE
                or sender.operator_paused
                or story_sender_unavailable(sender, self._settings) is not None
                or current.simulated != self._settings.dry_run
                or session_fingerprint(sender) != session_fingerprint(account)
            ):
                raise TemporaryGatewayError("Запуск отменён до отправки", code="dispatch_cancelled")
            cooldown = ensure_utc(sender.cooldown_until)
            if cooldown and cooldown > now:
                raise TemporaryGatewayError(
                    "Аккаунт на паузе",
                    code="account_pacing",
                    retry_after=max(1, int((cooldown - now).total_seconds())),
                )
            audience = await self._audience(session, campaign, subscriber_ids)
            if {s.id for s in audience} != set(subscriber_ids):
                raise PermanentGatewayError(
                    "Получатель исключён перед отправкой", code="recipient_excluded"
                )
            if task.dispatch_started_at is None:
                task.dispatch_started_at = now
                statement = insert(StoryExecutionReceipt).values(
                    receipt_key=self._receipt_key(task), kind=self.kind,
                    campaign_id=campaign.id, campaign_name=campaign.name, task_id=task.id,
                    account_id=account.id,
                    sender_telegram_user_id=account.telegram_user_id,
                    subscriber_id=task.subscriber_id if self._viewing else None,
                    telegram_user_id=audience[0].telegram_user_id if self._viewing else None,
                    simulated=campaign.simulated, quota_units=reserve_units, confirmed_units=0,
                    requested_subscriber_ids_json=json.dumps(subscriber_ids),
                    requested_telegram_user_ids_json=json.dumps(
                        [subscriber.telegram_user_id for subscriber in audience]
                    ),
                    created_at=now,
                )
                await session.execute(statement.on_conflict_do_update(
                    index_elements=[StoryExecutionReceipt.receipt_key],
                    set_={
                        "created_at": now, "quota_units": reserve_units, "account_id": account.id,
                        "sender_telegram_user_id": account.telegram_user_id,
                        "requested_telegram_user_ids_json": json.dumps(
                            [subscriber.telegram_user_id for subscriber in audience]
                        ),
                    },
                ))
                await session.commit()

    async def _process_next_task(self):
        claimed = await self._claim()
        if claimed is None:
            return False
        task, campaign, link, account, daily = claimed
        heartbeat = asyncio.create_task(self._heartbeat(task.id, task.lease_token))
        result = None
        subscribers = []
        error = None
        cancelled = False
        interrupted = False
        try:
            async with asyncio.timeout(180):
                result, subscribers = await self._execute(task, campaign, link, account, daily)
        except asyncio.CancelledError:
            cancelled = True
            interrupted = True
            error = PermanentGatewayError(
                "Выполнение прервано; результат неизвестен", code="delivery_unconfirmed"
            )
        except GatewayError as exc:
            interrupted = exc.code == "account_operation_lease_lost"
            error = (
                PermanentGatewayError(
                    "Право выполнения потеряно; результат Telegram неизвестен",
                    code="delivery_unconfirmed",
                )
                if exc.code == "account_operation_lease_lost"
                else exc
            )
        except Exception:
            interrupted = True
            logger.exception("Story task %s execution failed", task.id)
            error = PermanentGatewayError(
                "Не удалось подтвердить результат выполнения", code="delivery_unconfirmed"
            )
        if interrupted and error is not None and error.code == "delivery_unconfirmed":
            async with self._session_factory() as session:
                dispatched = await session.scalar(select(self.Task.dispatch_started_at).where(
                    self.Task.id == task.id
                ))
            if dispatched is None:
                error = TemporaryGatewayError(
                    "Подготовка прервана до изменения Telegram", code="preparation_failed",
                    retry_after=15,
                )
        try:
            # Retry only the DB write, never the Telegram operation.
            for attempt in range(4):
                try:
                    await self._finish(task, campaign, link, account, result, subscribers, error)
                    break
                except Exception as exc:
                    if not is_transient_sqlite_lock(exc) or attempt == 3:
                        raise
                    await asyncio.sleep(0.1 * (attempt + 1))
        finally:
            heartbeat.cancel()
            await asyncio.gather(heartbeat, return_exceptions=True)
        if cancelled:
            raise asyncio.CancelledError
        return True

    async def _finish(self, claimed, campaign, link, account, result, subscribers, error):
        now = utc_now()
        async with self._session_factory() as session:
            await lock_story_queue(session)
            task = await session.get(self.Task, claimed.id)
            if (
                not task
                or task.lease_token != claimed.lease_token
                or task.status != self.Status.RUNNING
            ):
                return
            assignment = await session.get(self.Link, link.id)
            sender = await session.get(Account, account.id)
            if result is not None:
                if not isinstance(result, StoryViewResult if self._viewing else StoryDelivery):
                    result = None
                    error = PermanentGatewayError(
                        "Шлюз вернул неверный тип результата истории", code="delivery_unconfirmed"
                    )
            if result is None and error is None:
                error = PermanentGatewayError(
                    "Шлюз не вернул результат истории", code="delivery_unconfirmed"
                )
            if result is not None:
                if result.simulated != campaign.simulated:
                    error = PermanentGatewayError(
                        "Режим результата не совпадает с кампанией", code="execution_mode_changed"
                    )
                elif self._viewing:
                    expected = await session.get(Subscriber, task.subscriber_id)
                    ids_valid = isinstance(result.viewed_story_ids, (tuple, list))
                    ids = tuple(result.viewed_story_ids) if ids_valid else ()
                    valid = (
                        expected is not None
                        and result.telegram_user_id == expected.telegram_user_id
                        and ids_valid
                        and type(result.stories_viewed) is int
                        and type(result.stories_found) is int
                        and type(result.reaction_sent) is bool
                        and all(type(i) is int and i > 0 for i in ids)
                        and result.stories_viewed == len(ids) == len(set(ids))
                        and result.stories_found >= len(ids)
                        and (not result.reaction_sent or (
                            campaign.send_reaction and result.reacted_story_id in ids
                            and result.reaction_emoji in (
                                STORY_REACTIONS if campaign.reaction_emoji == "random"
                                else campaign.reaction_emoji.split(",")
                            )
                        ))
                        and (result.reaction_sent or (
                            result.reaction_emoji is None and result.reacted_story_id is None
                        ))
                    )
                    if not valid:
                        error = PermanentGatewayError(
                            "Результат не соответствует получателю или ID историй",
                            code="delivery_unconfirmed",
                        )
                        result = None
                if self._viewing and result is not None and error is None:
                    task.stories_found = result.stories_found
                    task.stories_viewed = result.stories_viewed
                    task.reaction_sent = result.reaction_sent
                    task.reaction_emoji = result.reaction_emoji
                    task.status = (
                        self.Status.SUCCEEDED if result.stories_viewed else self.Status.SKIPPED
                    )
                    error = result.error
                    if assignment and result.stories_viewed:
                        event_at = ensure_utc(task.dispatch_started_at) or now
                        previous = ensure_utc(assignment.last_view_at)
                        if previous is None or previous.date() != event_at.date():
                            assignment.views_today = assignment.reactions_today = 0
                        assignment.last_view_at = event_at
                        assignment.views_today += result.stories_viewed
                        assignment.reactions_today += int(result.reaction_sent)
                    for story_id in result.viewed_story_ids if sender is not None else ():
                        await session.execute(
                            insert(StoryViewerRecord)
                            .values(
                                campaign_id=campaign.id,
                                account_id=account.id,
                                subscriber_id=claimed.subscriber_id,
                                story_id=story_id,
                                reacted=result.reaction_sent
                                and story_id == result.reacted_story_id,
                                emoji=result.reaction_emoji
                                if story_id == result.reacted_story_id
                                else None,
                                viewed_at=now,
                            )
                            .on_conflict_do_nothing()
                        )
                    if error:
                        task.status = self.Status.FAILED
                elif not self._viewing and result is not None and error is None and (
                    type(result.story_id) is int and result.story_id > 0
                    and type(result.tagged_count) is int
                ) and (
                    (
                        result.tagged_subscriber_ids is None
                        and result.tagged_count == len(subscribers)
                    )
                    or (
                        result.tagged_subscriber_ids is not None
                        and isinstance(result.tagged_subscriber_ids, (tuple, list))
                        and all(type(i) is int and i > 0 for i in result.tagged_subscriber_ids)
                        and result.tagged_count == len(result.tagged_subscriber_ids)
                        == len(set(result.tagged_subscriber_ids))
                        and result.tagged_count > 0
                        and set(result.tagged_subscriber_ids) <= {s.id for s in subscribers}
                    )
                ):
                    task.status = self.Status.SUCCEEDED
                    task.story_id, task.story_url = result.story_id, result.story_url
                    if assignment:
                        event_at = ensure_utc(task.dispatch_started_at) or now
                        previous = ensure_utc(assignment.last_story_at)
                        if previous is None or previous.date() != event_at.date():
                            assignment.stories_today = 0
                        assignment.last_story_at = event_at
                        assignment.stories_today += 1
                    for sub in subscribers:
                        if (
                            result.tagged_subscriber_ids is not None
                            and sub.id not in result.tagged_subscriber_ids
                        ):
                            continue
                        await session.execute(
                            insert(StoryTaggingMentionState)
                            .values(
                                campaign_id=campaign.id,
                                subscriber_id=sub.id,
                                story_id=result.story_id,
                                tagged_at=now,
                            )
                            .on_conflict_do_nothing()
                        )
                elif not self._viewing and error is None:
                    error = PermanentGatewayError(
                        "Telegram не подтвердил историю и все отметки", code="delivery_unconfirmed"
                    )
            if assignment:
                delay = (
                    random.uniform(campaign.delay_min_seconds, campaign.delay_max_seconds)
                    if (self._viewing)
                    else campaign.cooldown_seconds
                )
                assignment.next_action_at = now + timedelta(seconds=delay)
            if error:
                task.error_code = error.code
                task.error = error.safe_message[:1000]
                # Partial success is persisted, and must never be retried on a
                # different account. The failure remains visible to the operator.
                partial = result is not None
                pause_error = error
                if isinstance(error.__cause__, GatewayError):
                    pause_error = error.__cause__
                if sender and pause_error.code in GLOBAL_WAIT_CODES:
                    until = now + timedelta(seconds=max(1, pause_error.retry_after or 500))
                    if not sender.cooldown_until or ensure_utc(sender.cooldown_until) < until:
                        sender.cooldown_until = until
                        sender.cooldown_reason = pause_error.code
                elif assignment and pause_error.code in WAIT_CODES:
                    until = now + timedelta(seconds=max(1, pause_error.retry_after or 500))
                    assignment.next_action_at = max(
                        ensure_utc(assignment.next_action_at) or now, until
                    )
                account_error = error if error.code in ACCOUNT_CODES else pause_error
                if sender and account_error.code in ACCOUNT_CODES:
                    if account_error.code in {"premium_required", "story_mentions_require_premium"}:
                        if assignment:
                            assignment.enabled = False
                    elif account_error.code != "account_restricted" or not account_error.retryable:
                        sender.status = AccountStatus.PAUSED
                        if account_error.code in {
                            "account_dead", "account_unauthorized", "account_identity_mismatch"
                        }:
                            sender.authorized = False
                        sender.cooldown_reason = account_error.code
                        sender.last_error = account_error.safe_message[:500]
                if error.code in {"story_mentions_disabled", "execution_mode_changed"}:
                    current = await session.get(self.Campaign, campaign.id)
                    if current:
                        current.status = self.CampaignStatus.PAUSED
                rotate = error.code in ACCOUNT_CODES or error.code in WAIT_CODES
                if rotate and not partial:
                    task.attempt_count = max(0, task.attempt_count - 1)
                retry = (
                    not partial
                    and (error.retryable or rotate)
                    and error.code != "delivery_unconfirmed"
                )
                if error.code == "dispatch_cancelled":
                    task.attempt_count = max(0, task.attempt_count - 1)
                elif error.code in CONTENTION_CODES:
                    task.attempt_count = max(0, task.attempt_count - 1)
                elif retry and task.attempt_count >= task.max_attempts and not rotate:
                    retry = False
                if error.code == "story_mentions_disabled":
                    task.attempt_count = max(0, task.attempt_count - 1)
                    retry = True
                if retry:
                    task.status = self.Status.QUEUED
                    task.scheduled_for = now + timedelta(
                        seconds=(0 if rotate else max(1, error.retry_after or 15))
                    )
                else:
                    task.status = (
                        self.Status.SKIPPED
                        if error.code
                        in {
                            "recipient_excluded",
                            "privacy_restricted",
                            "recipient_unavailable",
                            "recipient_unresolvable",
                            "recipient_blacklisted",
                        }
                        else self.Status.FAILED
                    )
            else:
                task.error = task.error_code = None
                if self._viewing and result is not None:
                    if not result.stories_viewed:
                        task.error_code = (
                            "stories_already_viewed" if result.has_active_stories
                            else "no_active_stories"
                        )
                        task.error = (
                            "Истории уже просмотрены этим аккаунтом"
                            if result.has_active_stories else "Нет доступных активных историй"
                        )
                    elif result.result_code == "story_reaction_already_set":
                        task.error_code = result.result_code
                        task.error = "Просмотры подтверждены; такая реакция уже была установлена"
                if (
                    not self._viewing
                    and result is not None
                    and result.tagged_count < len(json.loads(task.tagged_subscriber_ids_json))
                ):
                    task.error_code = "recipients_excluded"
                    missing = len(json.loads(task.tagged_subscriber_ids_json)) - result.tagged_count
                    task.error = f"Не отмечено недоступных получателей: {missing}"
            if task.status != self.Status.QUEUED:
                task.finished_at = now
            release_story_task(task)
            await self._save_receipt(
                session, task, campaign, account, result, subscribers,
                next_action_at=assignment.next_action_at if assignment else None,
            )
            await session.flush()
            await self._complete(session)
            await session.commit()

    async def _save_receipt(
        self, session, task, campaign, account, result, subscribers, *, next_action_at=None
    ):
        key = self._receipt_key(task)
        receipt = await session.scalar(select(StoryExecutionReceipt).where(
            StoryExecutionReceipt.receipt_key == key
        ))
        if receipt is None:
            receipt = StoryExecutionReceipt(
                receipt_key=key, kind=self.kind, campaign_id=campaign.id,
                campaign_name=campaign.name, task_id=task.id, account_id=task.account_id,
                sender_telegram_user_id=account.telegram_user_id,
                subscriber_id=task.subscriber_id if self._viewing else None,
                simulated=campaign.simulated, quota_units=0, confirmed_units=0,
                created_at=utc_now(),
            )
            session.add(receipt)
        confirmed = (
            task.stories_viewed if self._viewing else int(task.status == self.Status.SUCCEEDED)
        )
        receipt.confirmed_units = confirmed
        receipt.error_code = task.error_code
        unknown = task.error_code in {
            "delivery_unconfirmed", "execution_mode_changed"
        } and task.dispatch_started_at is not None
        receipt.quota_units = max(receipt.quota_units, 1) if unknown else confirmed
        receipt.next_action_at = next_action_at
        if result is not None and confirmed:
            if self._viewing:
                receipt.telegram_user_id = result.telegram_user_id
                receipt.story_ids_json = json.dumps(result.viewed_story_ids)
                receipt.reaction_sent = result.reaction_sent
                receipt.reaction_emoji = result.reaction_emoji
            else:
                receipt.story_id = result.story_id
                receipt.tagged_subscriber_ids_json = json.dumps(
                    result.tagged_subscriber_ids if result.tagged_subscriber_ids is not None
                    else [subscriber.id for subscriber in subscribers]
                )
                tagged_ids = set(json.loads(receipt.tagged_subscriber_ids_json))
                receipt.tagged_telegram_user_ids_json = json.dumps([
                    subscriber.telegram_user_id for subscriber in subscribers
                    if subscriber.id in tagged_ids
                ])
