"""Competing operators/workers and large launches use real isolated SQLite."""

import sqlite3
from datetime import timedelta

import pytest
from sqlalchemy import event, select, text, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from proxima_traffic.db import is_transient_sqlite_lock
from proxima_traffic.direct_messages import DirectMessageService
from proxima_traffic.models import (
    Account,
    BroadcastSenderMode,
    Campaign,
    CampaignMode,
    CampaignRun,
    ChannelCommentRule,
    ChannelCommentRun,
    DirectCampaign,
    DirectLaunch,
    DirectLaunchStatus,
    DirectMessageTask,
    DirectMessageTaskStatus,
    ReactionTask,
    ReactionTaskStatus,
    RunStatus,
    Subscriber,
    SubscriberInviteCampaign,
    SubscriberInviteLaunch,
    SubscriberInviteTask,
    SubscriberList,
    SubscriberSegment,
    Target,
    ensure_utc,
    utc_now,
)
from proxima_traffic.services import ConflictError
from proxima_traffic.subscriber_invites import SubscriberInviteService


async def _launch(app, *, count=1, status=RunStatus.QUEUED):
    factory = app.state.database.session_factory
    async with factory() as session:
        account = Account(label="control-audit", ownership_confirmed=True)
        target = Target(chat_ref="@control_audit", title="Audit", approved_by_operator=True)
        session.add_all([account, target])
        await session.flush()
        campaign = Campaign(
            name="control-audit",
            mode=CampaignMode.BROADCAST,
            primary_account_id=account.id,
            target_id=target.id,
            primary_text="Hello",
        )
        session.add(campaign)
        await session.flush()
        runs = [
            CampaignRun(
                campaign_id=campaign.id,
                target_id=target.id,
                sender_account_id=account.id,
                request_key=f"control-audit:{i}",
                launch_key="control-audit",
                status=status,
                scheduled_for=utc_now(),
                primary_text_snapshot="Hello",
            )
            for i in range(count)
        ]
        session.add_all(runs)
        await session.commit()
        return [run.id for run in runs]


async def test_stop_large_launch_does_not_exceed_sqlite_bind_limit(app):
    ids = await _launch(app, count=1005)
    async with app.state.database.session_factory() as session:
        first = await session.get(CampaignRun, ids[0])
        session.add(
            ReactionTask(
                run_id=first.id,
                campaign_id=first.campaign_id,
                source_account_id=first.sender_account_id,
                reactor_account_id=first.sender_account_id,
                target_id=first.target_id,
                message_id=123,
                emoji="👍",
                status=ReactionTaskStatus.QUEUED,
                scheduled_for=utc_now(),
            )
        )
        await session.commit()

    def lower_limit(connection, record):
        connection.run_async(
            lambda driver: driver._execute(
                driver._conn.setlimit, sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 999
            )
        )

    await app.state.database.engine.dispose()
    event.listen(app.state.database.engine.sync_engine, "connect", lower_limit)
    assert await app.state.run_queue.cancel_launch(ids[0]) == 1006
    async with app.state.database.session_factory() as session:
        assert set(await session.scalars(select(CampaignRun.status))) == {RunStatus.CANCELLED}
        assert await session.scalar(select(ReactionTask.status)) == ReactionTaskStatus.CANCELLED


@pytest.mark.parametrize("operation", ["task", "launch", "chat_stop", "global_stop"])
async def test_cancel_cannot_erase_a_dispatch_committed_after_its_read(app, operation):
    [run_id] = await _launch(app)
    factory = app.state.database.session_factory
    competed = []

    async def dispatch():
        try:
            async with factory() as worker:
                await worker.execute(text("PRAGMA busy_timeout=1"))
                await worker.execute(
                    update(CampaignRun)
                    .where(CampaignRun.id == run_id, CampaignRun.status == RunStatus.QUEUED)
                    .values(
                        status=RunStatus.RUNNING,
                        lease_owner="worker",
                        lease_token="dispatch-token",
                        lease_until=utc_now() + timedelta(minutes=2),
                        dispatch_started_at=utc_now(),
                        dispatch_account_id=1,
                    )
                )
                await worker.commit()
                competed.append(True)
        except OperationalError as exc:
            assert is_transient_sqlite_lock(exc)
            competed.append(False)

    class CompetingSession(AsyncSession):
        async def get(self, entity, *args, **kwargs):
            result = await super().get(entity, *args, **kwargs)
            if entity is CampaignRun and not competed:
                await dispatch()
            return result

        async def scalars(self, statement, *args, **kwargs):
            result = await super().scalars(statement, *args, **kwargs)
            if not competed and "campaign_runs.status IN" in str(statement):
                await dispatch()
            return result

    app.state.run_queue._session_factory = async_sessionmaker(
        app.state.database.engine, class_=CompetingSession, expire_on_commit=False
    )
    if operation == "launch":
        await app.state.run_queue.cancel_launch(run_id)
    elif operation == "task":
        await app.state.run_queue.cancel(run_id)
    elif operation == "chat_stop":
        await app.state.run_queue.cancel_all_campaign_deliveries()
    else:
        await app.state.run_queue.cancel_all_with_summary()
    assert len(competed) == 1
    async with factory() as session:
        run = await session.get(CampaignRun, run_id)
        assert run.cancel_requested
        if competed[0]:
            assert run.status == RunStatus.RUNNING
            assert run.lease_token == "dispatch-token"
            assert run.dispatch_started_at is not None
        else:
            assert run.status == RunStatus.CANCELLED
            assert run.dispatch_started_at is None


async def test_second_retry_cannot_requeue_a_dispatch_that_already_started(app):
    [run_id] = await _launch(app, status=RunStatus.FAILED)
    factory = app.state.database.session_factory
    competed = []

    class CompetingSession(AsyncSession):
        async def scalars(self, statement, *args, **kwargs):
            result = await super().scalars(statement, *args, **kwargs)
            if not competed and "campaign_runs.status =" in str(statement):
                try:
                    async with factory() as worker:
                        await worker.execute(text("PRAGMA busy_timeout=1"))
                        await worker.execute(
                            update(CampaignRun)
                            .where(CampaignRun.id == run_id)
                            .values(
                                status=RunStatus.RUNNING,
                                lease_token="new-owner-token",
                                lease_owner="new-owner",
                                lease_until=utc_now() + timedelta(minutes=2),
                                dispatch_started_at=utc_now(),
                            )
                        )
                        await worker.commit()
                        competed.append(True)
                except OperationalError as exc:
                    assert is_transient_sqlite_lock(exc)
                    competed.append(False)
            return result

    app.state.run_queue._session_factory = async_sessionmaker(
        app.state.database.engine, class_=CompetingSession, expire_on_commit=False
    )
    await app.state.run_queue.retry_failed_launch(run_id)
    assert len(competed) == 1
    async with factory() as session:
        run = await session.get(CampaignRun, run_id)
        if competed[0]:
            assert run.status == RunStatus.RUNNING
            assert run.lease_token == "new-owner-token"
        else:
            assert run.status == RunStatus.QUEUED
            assert run.dispatch_started_at is None


async def _subscriber_queue(app, *, inviting, count=1):
    CampaignModel = SubscriberInviteCampaign if inviting else DirectCampaign
    Launch = SubscriberInviteLaunch if inviting else DirectLaunch
    Task = SubscriberInviteTask if inviting else DirectMessageTask
    extra = (
        {"destination_ref": "@owned", "destination_key": "@owned"} if inviting
        else {"primary_text": "Hello"}
    )
    snapshot = (
        {"destination_ref_snapshot": "@owned", "destination_key_snapshot": "@owned"} if inviting
        else {"primary_text_snapshot": "Hello"}
    )
    async with app.state.database.session_factory() as session:
        audience = SubscriberList(name="Stop audit")
        session.add(audience)
        await session.flush()
        campaign = CampaignModel(name="Stop audit", subscriber_list_id=audience.id, **extra)
        session.add(campaign)
        await session.flush()
        launch = Launch(
            campaign_id=campaign.id,
            subscriber_list_id=audience.id,
            segment_snapshot=SubscriberSegment.ALL,
            recipient_limit_snapshot=count,
            contact_cooldown_days_snapshot=0,
            account_ids_snapshot_json="[]",
            consent_confirmed_at=utc_now(),
            total_tasks=count,
            **snapshot,
        )
        session.add(launch)
        await session.flush()
        recipients = [Subscriber(telegram_user_id=800000 + i) for i in range(count + 1)]
        session.add_all(recipients)
        await session.flush()
        for i, recipient in enumerate(recipients):
            setattr(
                recipient,
                "reserved_invite_launch_id" if inviting else "reserved_direct_launch_id",
                launch.id,
            )
            session.add(
                Task(
                    launch_id=launch.id,
                    subscriber_id=recipient.id,
                    status=(
                        DirectMessageTaskStatus.QUEUED if i < count
                        else DirectMessageTaskStatus.RUNNING
                    ),
                )
            )
        await session.commit()
        return launch.id, recipients[-1].id


@pytest.mark.parametrize("inviting", [False, True], ids=["direct", "invite"])
@pytest.mark.parametrize("global_stop", [False, True], ids=["individual", "global"])
async def test_large_subscriber_stop_preserves_running_reservation(app, inviting, global_stop):
    launch_id, running_recipient = await _subscriber_queue(app, inviting=inviting, count=1005)

    def lower_limit(connection, record):
        connection.run_async(
            lambda driver: driver._execute(
                driver._conn.setlimit, sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 999
            )
        )

    await app.state.database.engine.dispose()
    event.listen(app.state.database.engine.sync_engine, "connect", lower_limit)
    if global_stop:
        await app.state.run_queue.cancel_all_with_summary()
    else:
        Service = SubscriberInviteService if inviting else DirectMessageService
        service = Service(
            app.state.database.session_factory, app.state.gateway,
            app.state.campaign_runner, app.state.settings, worker_id="stop-audit",
        )
        assert await service.cancel_launch(launch_id) == 1005
    reserved = (
        Subscriber.reserved_invite_launch_id if inviting else Subscriber.reserved_direct_launch_id
    )
    async with app.state.database.session_factory() as session:
        assert list(await session.scalars(select(Subscriber.id).where(reserved.is_not(None)))) == [
            running_recipient
        ]


@pytest.mark.parametrize("status", [DirectLaunchStatus.SUCCEEDED, DirectLaunchStatus.FAILED])
async def test_old_invite_cancel_button_preserves_terminal_launch(app, status):
    launch_id, _ = await _subscriber_queue(app, inviting=True)
    async with app.state.database.session_factory() as session:
        launch = await session.get(SubscriberInviteLaunch, launch_id)
        launch.status = status
        await session.execute(
            update(SubscriberInviteTask).values(
                status=(DirectMessageTaskStatus.SUCCEEDED if status == DirectLaunchStatus.SUCCEEDED
                        else DirectMessageTaskStatus.FAILED)
            )
        )
        await session.commit()
    service = SubscriberInviteService(
        app.state.database.session_factory, app.state.gateway,
        app.state.campaign_runner, app.state.settings, worker_id="stop-audit",
    )
    assert await service.cancel_launch(launch_id) == 0
    async with app.state.database.session_factory() as session:
        launch = await session.get(SubscriberInviteLaunch, launch_id)
        assert launch.status == status
        assert not launch.cancel_requested


@pytest.mark.parametrize("status", [ReactionTaskStatus.QUEUED, ReactionTaskStatus.RUNNING])
async def test_chat_stop_preserves_comment_reactions(app, status):
    [run_id] = await _launch(app)
    async with app.state.database.session_factory() as session:
        run = await session.get(CampaignRun, run_id)
        rule = ChannelCommentRule(
            name="Comment rule", channel_ref="@comment_audit",
            primary_account_id=run.sender_account_id, primary_text="Comment",
        )
        session.add(rule)
        await session.flush()
        comment = ChannelCommentRun(rule_id=rule.id, source_post_id=123)
        session.add(comment)
        await session.flush()
        reaction = ReactionTask(
            channel_comment_run_id=comment.id,
            source_account_id=run.sender_account_id,
            reactor_account_id=run.sender_account_id,
            message_id=456,
            emoji="👍",
            status=status,
        )
        session.add(reaction)
        await session.commit()
        reaction_id = reaction.id
    result = await app.state.run_queue.cancel_all_campaign_deliveries()
    assert result.queued_reactions == result.running_reactions == 0
    async with app.state.database.session_factory() as session:
        reaction = await session.get(ReactionTask, reaction_id)
        assert reaction.status == status
        assert not reaction.cancel_requested


@pytest.mark.parametrize("independent", [False, True], ids=["distributed", "independent"])
async def test_frequency_edit_uses_the_matching_sender_timeline(app, independent):
    ids = await _launch(app, count=4)
    now = utc_now()
    mode = BroadcastSenderMode.INDEPENDENT if independent else BroadcastSenderMode.DISTRIBUTED
    async with app.state.database.session_factory() as session:
        second = Account(label="Second sender", ownership_confirmed=True)
        session.add(second)
        await session.flush()
        for i, run_id in enumerate(ids):
            run = await session.get(CampaignRun, run_id)
            run.sender_mode_snapshot = mode
            run.repeat_until = now + timedelta(days=1)
            if i % 2:
                run.sender_account_id = second.id
            if i < 2:
                run.status = RunStatus.SUCCEEDED
                run.finished_at = now - timedelta(minutes=2 if i else 20)
            else:
                run.cycle_index = 1
                run.scheduled_for = now + timedelta(hours=1)
        await session.commit()
    assert await app.state.run_queue.update_active_launch(
        ids[0], no_timer_interval_seconds=600,
    ) == 2
    async with app.state.database.session_factory() as session:
        first = await session.get(CampaignRun, ids[2])
        second = await session.get(CampaignRun, ids[3])
        expected_first = now if independent else now + timedelta(minutes=8)
        assert abs((ensure_utc(first.scheduled_for) - expected_first).total_seconds()) < 2
        assert ensure_utc(second.scheduled_for) == now + timedelta(minutes=8)


async def test_active_edit_cannot_add_a_caption_to_a_video_note(app):
    [run_id] = await _launch(app)
    async with app.state.database.session_factory() as session:
        run = await session.get(CampaignRun, run_id)
        run.primary_text_snapshot = ""
        run.primary_media_path_snapshot = "clip.mp4"
        run.primary_media_kind_snapshot = "video_note"
        await session.commit()
    with pytest.raises(ConflictError):
        await app.state.run_queue.update_active_launch(run_id, primary_text="New caption")
    async with app.state.database.session_factory() as session:
        run = await session.get(CampaignRun, run_id)
        assert run.primary_text_snapshot == ""


async def test_large_launch_frequency_edit_does_not_expand_target_ids(app):
    ids = await _launch(app, count=1005)
    async with app.state.database.session_factory() as session:
        for i, run_id in enumerate(ids):
            target = Target(chat_ref=f"@edit_audit_{i}", title=f"Chat {i}")
            session.add(target)
            await session.flush()
            run = await session.get(CampaignRun, run_id)
            run.target_id = target.id
            run.repeat_until = utc_now() + timedelta(days=1)
        await session.commit()

    def lower_limit(connection, record):
        connection.run_async(
            lambda driver: driver._execute(
                driver._conn.setlimit, sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 999
            )
        )

    await app.state.database.engine.dispose()
    event.listen(app.state.database.engine.sync_engine, "connect", lower_limit)
    assert await app.state.run_queue.update_active_launch(
        ids[0], no_timer_interval_seconds=600,
    ) == len(ids)
