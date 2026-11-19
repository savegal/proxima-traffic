"""Operator changes made during preparation still fence the final Telegram RPC."""

import asyncio
from datetime import timedelta

import pytest
from sqlalchemy import select

from proxima_traffic.channel_comments import ChannelCommentService
from proxima_traffic.gateways import (
    ChannelCommentDelivery,
    ChannelCommentPreflight,
    ChannelPost,
    ChannelPostScan,
    SentMessage,
)
from proxima_traffic.models import (
    Account,
    AccountSessionSource,
    AccountStatus,
    ActionLog,
    Campaign,
    CampaignMode,
    CampaignRun,
    ChannelCommentMessage,
    ChannelCommentMode,
    ChannelCommentRun,
    ChannelCommentRunStatus,
    RunStatus,
    Target,
    ensure_utc,
    utc_now,
)


class PreparedGateway:
    simulated = False
    supports_channel_comment_dispatch_hook = True
    supports_campaign_dispatch_hook = True

    def __init__(self):
        self.preparing = asyncio.Event()
        self.release = asyncio.Event()
        self.calls = 0

    async def preflight_channel_comments(self, **kwargs):
        return ChannelCommentPreflight("Channel", 100, 10)

    async def send_channel_comment(self, *, before_send, **kwargs):
        self.preparing.set()
        await self.release.wait()
        await before_send()
        self.calls += 1
        return ChannelCommentDelivery(101, 10, -1000000000042, 7)

    async def send_content(self, *, before_send, **kwargs):
        self.preparing.set()
        await self.release.wait()
        await before_send()
        self.calls += 1
        return SentMessage(101, simulated=False)


async def _account(app, label="Dispatch followup"):
    async with app.state.database.session_factory() as session:
        account = Account(
            label=label, ownership_confirmed=True, authorized=True,
            session_source=AccountSessionSource.SESSION_STRING,
            session_encrypted="original", api_id=1, api_hash_encrypted="test-api-hash",
        )
        session.add(account)
        await session.commit()
        return account.id


@pytest.mark.parametrize(
    "change", ["disabled", "ownership", "unauthorized", "cooldown", "session", "operator_pause"],
)
async def test_comment_rechecks_sender_after_preparation(app, change):
    account_id = await _account(app)
    gateway = PreparedGateway()
    service = ChannelCommentService(
        app.state.database.session_factory, gateway,
        app.state.campaign_runner, app.state.settings,
    )
    rule = await service.create_rule(
        name="Dispatch followup", channel_ref="@dispatch_followup",
        mode=ChannelCommentMode.SINGLE, primary_account_id=account_id,
        primary_text="Comment", initial_delay_seconds=0,
    )
    await service._store_scan(rule.id, ChannelPostScan("Channel", (ChannelPost(100, utc_now()),)))
    app.state.settings.dry_run = False
    task = asyncio.create_task(service.process_next())
    try:
        await asyncio.wait_for(gateway.preparing.wait(), timeout=5)
        until = utc_now() + timedelta(minutes=15)
        async with app.state.database.session_factory() as session:
            account = await session.get(Account, account_id)
            if change == "disabled":
                account.status = AccountStatus.DISABLED
            elif change == "ownership":
                account.ownership_confirmed = False
            elif change == "unauthorized":
                account.authorized = False
            elif change == "cooldown":
                account.cooldown_until = until
            elif change == "operator_pause":
                account.operator_paused = True
            else:
                account.session_encrypted = "replacement"
            await session.commit()
        gateway.release.set()
        assert await task
        assert gateway.calls == 0
        async with app.state.database.session_factory() as session:
            run = await session.scalar(select(ChannelCommentRun))
            assert run.dispatch_started_at is None
            assert run.sent_steps == 0
            assert await session.scalar(select(ChannelCommentMessage.id)) is None
            if change == "cooldown":
                assert run.status == ChannelCommentRunStatus.QUEUED
                assert ensure_utc(run.scheduled_for) >= until
                assert run.attempt_count == 0
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_broadcast_window_cannot_expire_while_uploading_and_still_send(app):
    account_id = await _account(app)
    gateway = PreparedGateway()
    app.state.campaign_runner._gateway = gateway
    app.state.run_queue._delivery_mode = False
    async with app.state.database.session_factory() as session:
        target = Target(chat_ref="@dispatch_followup", title="Chat", approved_by_operator=True)
        session.add(target)
        await session.flush()
        campaign = Campaign(
            name="Dispatch deadline", mode=CampaignMode.BROADCAST,
            primary_account_id=account_id, target_id=target.id, primary_text="Post",
            smart_timer_mode=True, smart_duration_seconds=3600,
        )
        session.add(campaign)
        await session.commit()
        campaign_id = campaign.id
    [queued] = await app.state.run_queue.enqueue_campaign(campaign_id, "dispatch-deadline")
    task = asyncio.create_task(app.state.queue_worker.process_next())
    try:
        await asyncio.wait_for(gateway.preparing.wait(), timeout=5)
        async with app.state.database.session_factory() as session:
            run = await session.get(CampaignRun, queued.id)
            run.repeat_until = utc_now() - timedelta(seconds=1)
            await session.commit()
        gateway.release.set()
        result = await task
        assert gateway.calls == 0
        assert result.status == RunStatus.CANCELLED
        async with app.state.database.session_factory() as session:
            assert await session.scalar(select(ActionLog.external_message_id)) is None
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize("change", ["session", "operator_pause"])
async def test_chat_broadcast_rechecks_sender_identity_at_dispatch(app, change):
    account_id = await _account(app)
    gateway = PreparedGateway()
    app.state.campaign_runner._gateway = gateway
    app.state.run_queue._delivery_mode = False
    async with app.state.database.session_factory() as session:
        target = Target(chat_ref="@dispatch_followup", title="Chat", approved_by_operator=True)
        session.add(target)
        await session.flush()
        campaign = Campaign(
            name="Sender dispatch", mode=CampaignMode.BROADCAST,
            primary_account_id=account_id, target_id=target.id, primary_text="Post",
        )
        session.add(campaign)
        await session.commit()
        campaign_id = campaign.id
    [run] = await app.state.run_queue.enqueue_campaign(campaign_id, "sender-dispatch")
    task = asyncio.create_task(app.state.queue_worker.process_next())
    try:
        await asyncio.wait_for(gateway.preparing.wait(), timeout=5)
        async with app.state.database.session_factory() as session:
            account = await session.get(Account, account_id)
            if change == "session":
                account.session_encrypted = "replacement"
            else:
                account.operator_paused = True
            await session.commit()
        gateway.release.set()
        await task
        assert gateway.calls == 0
        async with app.state.database.session_factory() as session:
            stored = await session.get(CampaignRun, run.id)
            assert stored.dispatch_started_at is None
            assert stored.primary_message_id is None
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize("legacy_snapshot", [False, True])
async def test_started_dialogue_can_finish_after_window_expires(app, legacy_snapshot):
    primary_id = await _account(app)
    reply_id = await _account(app, "Reply sender")
    gateway = PreparedGateway()
    gateway.release.set()
    app.state.campaign_runner._gateway = gateway
    app.state.run_queue._delivery_mode = False
    async with app.state.database.session_factory() as session:
        target = Target(chat_ref="@dispatch_followup", title="Chat", approved_by_operator=True)
        session.add(target)
        await session.flush()
        campaign = Campaign(
            name="Finish dialogue", mode=CampaignMode.DIALOGUE,
            primary_account_id=primary_id, reply_account_id=reply_id,
            target_id=target.id, primary_text="Question", reply_text="Answer",
            reply_delay_seconds=0, smart_timer_mode=True, smart_duration_seconds=3600,
        )
        session.add(campaign)
        await session.commit()
        campaign_id = campaign.id
    [run] = await app.state.run_queue.enqueue_campaign(campaign_id, "finish-dialogue")
    first = await app.state.queue_worker.process_next()
    assert first.status == RunStatus.QUEUED
    assert first.dialogue_step_index == 1
    async with app.state.database.session_factory() as session:
        stored = await session.get(CampaignRun, run.id)
        stored.repeat_until = utc_now() - timedelta(seconds=1)
        stored.scheduled_for = utc_now() - timedelta(seconds=1)
        if legacy_snapshot:
            stored.dialogue_steps_snapshot_json = None
            stored.dialogue_step_index = 0
        await session.commit()
    finished = await app.state.queue_worker.process_next()
    assert finished.status == RunStatus.SUCCEEDED
    assert finished.dialogue_step_index == 2
    assert gateway.calls == 2
