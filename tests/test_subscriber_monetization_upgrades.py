"""Comprehensive offline regression tests for subscriber monetization upgrades."""

from __future__ import annotations

import shutil
from contextlib import asynccontextmanager
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.fsm.storage.memory import MemoryStorage
from cryptography.fernet import Fernet
from sqlalchemy import func, or_, select
from telethon import errors as telethon_errors
from telethon import types as telethon_types

from proxima_traffic.blacklist_import import subscriber_blacklisted_condition
from proxima_traffic.bot import handlers, story_tagging_ui, story_viewer_ui
from proxima_traffic.bot.renderers import dashboard_text
from proxima_traffic.bot.repository import AdminRepository
from proxima_traffic.bot.states import (
    StoryTaggingCreateState,
    StoryViewerCreateState,
    SubscriberInviteCreateState,
)
from proxima_traffic.config import Settings
from proxima_traffic.db import Database
from proxima_traffic.direct_messages import DirectMessageService
from proxima_traffic.gateways import (
    DirectRecipient,
    DryRunGateway,
    PermanentGatewayError,
)
from proxima_traffic.live_gateway import TelethonGateway
from proxima_traffic.models import (
    Account,
    AccountStatus,
    DirectLaunch,
    DirectLaunchStatus,
    DirectMessageTaskStatus,
    MentionBlacklistEntry,
    MentionBlacklistUsernameEntry,
    ProxyAssignment,
    ProxyEndpoint,
    ProxyProtocol,
    ProxyStatus,
    StoryCampaignStatus,
    StoryTaggingCampaign,
    StoryTaggingTask,
    StoryTaskStatus,
    StoryViewerCampaign,
    StoryViewerCampaignStatus,
    StoryViewerTask,
    StoryViewerTaskStatus,
    Subscriber,
    SubscriberInviteLaunch,
    SubscriberInviteTask,
    SubscriberList,
    SubscriberListMember,
    SubscriberListStatus,
    SubscriberSegment,
    SubscriberStats,
    utc_now,
)
from proxima_traffic.proxies import ProxyService
from proxima_traffic.services import CampaignRunner, ConflictError, RunQueue
from proxima_traffic.story_tagging import StoryTaggingService, StoryTaggingWorker
from proxima_traffic.story_viewer import StoryViewerService, StoryViewerWorker
from proxima_traffic.subscriber_invites import SubscriberInviteService


async def _make_db(tmp_path, schema_template, name: str = "test.db") -> Database:
    path = tmp_path / name
    shutil.copy2(schema_template, path)
    return Database(f"sqlite+aiosqlite:///{path}")


def _make_fsm_state() -> FSMContext:
    return FSMContext(MemoryStorage(), StorageKey(bot_id=1, chat_id=2, user_id=2))


def _live_settings(tmp_path, **kwargs) -> Settings:
    return Settings(
        dry_run=False,
        live_execution_armed=True,
        admin_api_key="test-live-secret-key-987654321",
        proxy_encryption_key=Fernet.generate_key().decode(),
        account_encryption_key=Fernet.generate_key().decode(),
        media_storage_path=str(tmp_path / "media"),
        **kwargs,
    )


async def test_global_stop_halts_story_campaigns_and_dashboard_counts_stories(
    tmp_path, schema_template
) -> None:
    db = await _make_db(tmp_path, schema_template, "global_stop.db")
    try:
        async with db.session_factory() as session:
            account = Account(label="story-acc", status=AccountStatus.ACTIVE)
            sub_list = SubscriberList(
                name="Общая база подписчиков",
                member_count=1,
                status=SubscriberListStatus.READY,
            )
            sub = Subscriber(telegram_user_id=10001, username="alice", is_premium=True)
            session.add_all([account, sub_list, sub])
            await session.flush()
            session.add(
                SubscriberListMember(subscriber_list_id=sub_list.id, subscriber_id=sub.id)
            )
            tag_camp = StoryTaggingCampaign(
                name="Tag 1",
                subscriber_list_id=sub_list.id,
                status=StoryCampaignStatus.ACTIVE,
                media_path="story.jpg",
                media_kind="photo",
                total_target_tags=1,
            )
            view_camp = StoryViewerCampaign(
                name="View 1",
                subscriber_list_id=sub_list.id,
                status=StoryViewerCampaignStatus.ACTIVE,
                max_targets=1,
            )
            session.add_all([tag_camp, view_camp])
            await session.flush()
            session.add(
                StoryTaggingTask(
                    campaign_id=tag_camp.id,
                    status=StoryTaskStatus.QUEUED,
                    tagged_subscriber_ids_json=f"[{sub.id}]",
                    tagged_usernames_json='["alice"]',
                )
            )
            session.add(
                StoryViewerTask(
                    campaign_id=view_camp.id,
                    subscriber_id=sub.id,
                    status=StoryViewerTaskStatus.QUEUED,
                )
            )
            await session.commit()
            tag_camp_id = tag_camp.id
            view_camp_id = view_camp.id

        repo = AdminRepository(db.session_factory)
        stats = await repo.dashboard()
        assert stats.story_tagging_queued_tasks == 1
        assert stats.story_viewer_queued_tasks == 1
        rendered = dashboard_text(stats, dry_run=True)
        assert "Истории" in rendered

        queue = RunQueue(
            db.session_factory, lease_seconds=60, max_attempts=1, retry_base_seconds=10
        )
        summary = await queue.cancel_all_with_summary()
        assert summary.story_tagging_campaigns == 1
        assert summary.story_tagging_tasks == 1
        assert summary.story_viewer_campaigns == 1
        assert summary.story_viewer_tasks == 1
        assert summary.launch_count >= 2
        assert summary.task_count >= 2

        async with db.session_factory() as session:
            t_camp = await session.get(StoryTaggingCampaign, tag_camp_id)
            v_camp = await session.get(StoryViewerCampaign, view_camp_id)
            assert t_camp is not None and t_camp.status == StoryCampaignStatus.PAUSED
            assert v_camp is not None and v_camp.status == StoryViewerCampaignStatus.PAUSED
            t_tasks = list(await session.scalars(select(StoryTaggingTask)))
            v_tasks = list(await session.scalars(select(StoryViewerTask)))
            assert t_tasks[0].status == StoryTaskStatus.CANCELLED
            assert t_tasks[0].error_code == "global_stop"
            assert v_tasks[0].status == StoryViewerTaskStatus.CANCELLED
            assert v_tasks[0].error_code == "global_stop"
    finally:
        await db.dispose()


async def test_blacklist_cancels_queued_story_viewer_tasks_by_id_and_username(
    tmp_path, schema_template
) -> None:
    db = await _make_db(tmp_path, schema_template, "bl_stories.db")
    settings = Settings(dry_run=True, media_storage_path=str(tmp_path / "media"))
    gateway = DryRunGateway()
    runner = CampaignRunner(db.session_factory, gateway, settings=settings)
    dm = DirectMessageService(db.session_factory, gateway, runner, settings, worker_id="test")
    try:
        async with db.session_factory() as session:
            sub_list = SubscriberList(
                name="Общая база подписчиков",
                member_count=3,
                status=SubscriberListStatus.READY,
            )
            s1 = Subscriber(telegram_user_id=20001, username="user_one")
            s2 = Subscriber(telegram_user_id=20002, username="MixedCaseName")
            s3 = Subscriber(telegram_user_id=20003, username="kept_user")
            session.add_all([sub_list, s1, s2, s3])
            await session.flush()
            camp = StoryViewerCampaign(
                name="SV",
                subscriber_list_id=sub_list.id,
                status=StoryViewerCampaignStatus.ACTIVE,
                max_targets=3,
            )
            session.add(camp)
            await session.flush()
            for sub in (s1, s2, s3):
                session.add(
                    SubscriberListMember(subscriber_list_id=sub_list.id, subscriber_id=sub.id)
                )
                session.add(
                    StoryViewerTask(
                        campaign_id=camp.id,
                        subscriber_id=sub.id,
                        status=StoryViewerTaskStatus.QUEUED,
                    )
                )
            await session.commit()
            s1_id, s2_id, s3_id = s1.id, s2.id, s3.id

        res = await dm.add_blacklist_entries([20001], usernames=["@mixedcasename"])
        assert res.cancelled_story_viewer_tasks == 2
        assert res.cancelled_tasks == 2

        async with db.session_factory() as session:
            tasks = {
                t.subscriber_id: t
                for t in await session.scalars(select(StoryViewerTask))
            }
            assert tasks[s1_id].status == StoryViewerTaskStatus.SKIPPED
            assert tasks[s1_id].error_code == "recipient_blacklisted"
            assert tasks[s2_id].status == StoryViewerTaskStatus.SKIPPED
            assert tasks[s2_id].error_code == "recipient_blacklisted"
            assert tasks[s3_id].status == StoryViewerTaskStatus.QUEUED

        res_bulk = await dm.add_blacklist_entries_bulk([], usernames=["@KEPT_USER"])
        assert res_bulk.cancelled_story_viewer_tasks == 1
        async with db.session_factory() as session:
            t3 = await session.scalar(
                select(StoryViewerTask).where(StoryViewerTask.subscriber_id == s3_id)
            )
            assert t3 is not None and t3.status == StoryViewerTaskStatus.SKIPPED
    finally:
        await db.dispose()


async def test_live_direct_send_before_send_identity_and_verify_normalization(
    tmp_path, schema_template
) -> None:
    db = await _make_db(tmp_path, schema_template, "live_dm.db")
    settings = _live_settings(tmp_path)
    gateway = TelethonGateway(db.session_factory, settings)
    try:
        account = Account(
            id=1,
            label="live-1",
            status=AccountStatus.ACTIVE,
            telegram_user_id=777,
            authorized=True,
            session_encrypted="fake",
            api_id=12345,
            api_hash_encrypted="hash",
        )
        recipient = DirectRecipient(
            telegram_user_id=9001, username="target_user", access_hash=12345
        )

        # 1. Sender identity mismatch must reject BEFORE before_send is invoked.
        before_calls = 0

        async def mark_before() -> None:
            nonlocal before_calls
            before_calls += 1

        wrong_client = SimpleNamespace(
            get_me=AsyncMock(return_value=SimpleNamespace(id=888, bot=False)),
            get_input_entity=AsyncMock(),
            send_message=AsyncMock(),
        )

        @asynccontextmanager
        async def noop_op(account_id):
            yield

        gateway._account_operation = noop_op  # type: ignore[method-assign]
        gateway._ensure_client = AsyncMock(return_value=wrong_client)  # type: ignore[method-assign]
        with pytest.raises(PermanentGatewayError) as exc_info:
            await gateway.send_direct_content(
                account=account,
                recipient=recipient,
                text="Hi",
                idempotency_key="dm:test:mismatch",
                before_send=mark_before,
            )
        assert exc_info.value.code == "account_unauthorized"
        assert before_calls == 0

        # 2. Resolution failure must NOT call before_send.
        resolve_fail_client = SimpleNamespace(
            get_me=AsyncMock(return_value=SimpleNamespace(id=777, bot=False)),
            get_entity=AsyncMock(side_effect=telethon_errors.UsernameInvalidError(None)),
            send_message=AsyncMock(),
        )

        gateway._ensure_client = AsyncMock(return_value=resolve_fail_client)  # type: ignore[method-assign]
        with pytest.raises(PermanentGatewayError):
            await gateway.send_direct_content(
                account=account,
                recipient=recipient,
                text="Hi",
                idempotency_key="dm:test:resolvefail",
                before_send=mark_before,
            )
        assert before_calls == 0

        # 3. Successful send invokes before_send right before send_message,
        #    and _verify_direct_delivery tolerates CRLF / trimmed whitespace.
        sent_peer = telethon_types.PeerUser(user_id=9001)
        fetched = SimpleNamespace(
            id=55,
            out=True,
            peer_id=sent_peer,
            raw_text="Line 1\nLine 2",
            message="Line 1\nLine 2",
            media=None,
        )
        resolved_user = SimpleNamespace(
            id=9001,
            bot=False,
            deleted=False,
            access_hash=12345,
            username="Target_User",
        )
        class OkClient:
            get_me = AsyncMock(return_value=SimpleNamespace(id=777, bot=False))
            get_entity = AsyncMock(return_value=resolved_user)
            get_input_entity = AsyncMock(
                return_value=telethon_types.InputPeerUser(9001, 12345)
            )
            get_messages = AsyncMock(return_value=fetched)

            async def __call__(self, req):
                return SimpleNamespace(id=55)

        gateway._ensure_client = AsyncMock(return_value=OkClient())  # type: ignore[method-assign]
        delivery = await gateway.send_direct_content(
            account=account,
            recipient=recipient,
            text="  Line 1\r\nLine 2  ",
            idempotency_key="dm:test:ok",
            before_send=mark_before,
        )
        assert before_calls == 1
        assert delivery.message_id == 55
        assert delivery.telegram_user_id == 9001
    finally:
        await db.dispose()


async def test_normal_dm_live_rejects_spambot_restricted_accounts(
    tmp_path, schema_template, monkeypatch
) -> None:
    db = await _make_db(tmp_path, schema_template, "dm_spambot.db")
    settings = _live_settings(tmp_path)
    gateway = DryRunGateway()
    runner = CampaignRunner(db.session_factory, gateway, settings=settings)
    dm = DirectMessageService(db.session_factory, gateway, runner, settings, worker_id="test")
    try:
        async with db.session_factory() as session:
            restricted = Account(
                label="acc-restricted",
                status=AccountStatus.ACTIVE,
                ownership_confirmed=True,
                authorized=True,
                session_encrypted="session-1",
                api_id=12345,
                api_hash_encrypted="hash-1",
                spambot_status="active_restriction",
            )
            clean = Account(
                label="acc-clean",
                status=AccountStatus.ACTIVE,
                ownership_confirmed=True,
                authorized=True,
                session_encrypted="session-2",
                api_id=12345,
                api_hash_encrypted="hash-2",
                spambot_status="free",
            )
            sub_list = SubscriberList(
                name="Общая база подписчиков",
                member_count=1,
                username_count=1,
                status=SubscriberListStatus.READY,
            )
            sub = Subscriber(telegram_user_id=30001, username="alice")
            session.add_all([restricted, clean, sub_list, sub])
            await session.flush()
            session.add(
                SubscriberListMember(subscriber_list_id=sub_list.id, subscriber_id=sub.id)
            )
            await session.commit()
            restricted_id, clean_id, list_id = restricted.id, clean.id, sub_list.id

        with pytest.raises(ConflictError):
            await dm.validate_sender_accounts([restricted_id], operation_kind="message")

        with pytest.raises(ConflictError):
            await dm.create_campaign(
                name="DM restricted",
                subscriber_list_id=list_id,
                segment=SubscriberSegment.ALL,
                recipient_limit=1,
                contact_cooldown_days=30,
                account_ids=[restricted_id],
                text="Hello",
            )

        camp = await dm.create_campaign(
            name="DM clean",
            subscriber_list_id=list_id,
            segment=SubscriberSegment.ALL,
            recipient_limit=1,
            contact_cooldown_days=30,
            account_ids=[clean_id],
            text="Hello",
        )
        # Account gets restricted after campaign creation -> launch_campaign must reject.
        async with db.session_factory() as session:
            acc = await session.get(Account, clean_id)
            assert acc is not None
            acc.spambot_status = "active_restriction"
            await session.commit()
        with pytest.raises(ConflictError):
            await dm.launch_campaign(camp.id, consent_confirmed=True)

        # Bulk select in live mode never falls back to restricted accounts.
        state = _make_fsm_state()
        await state.update_data(direct_account_ids=[])
        repo = SimpleNamespace(
            active_owned_accounts=AsyncMock(return_value=[restricted])
        )
        edit = AsyncMock()
        monkeypatch.setattr(handlers, "_edit_callback", edit)
        await handlers.bulk_select_direct_accounts(
            SimpleNamespace(data="dm:new:accounts:all"), state, repo, settings
        )
        assert (await state.get_data())["direct_account_ids"] == []
    finally:
        await db.dispose()


async def test_service_action_stops_hammering_restricted_sender_in_same_launch(
    tmp_path, schema_template
) -> None:
    db = await _make_db(tmp_path, schema_template, "service_failfast.db")
    settings = Settings(
        dry_run=True,
        media_storage_path=str(tmp_path / "media"),
        account_restriction_cooldown_hours=0,
        account_require_proxy=False,
    )
    calls_by_account: dict[int, int] = {}

    class TrackingGateway(DryRunGateway):
        async def perform_direct_service_action(
            self,
            *,
            account,
            recipient,
            operation_kind,
            auto_delete_seconds=None,
            premium_only=False,
            before_action=None,
        ):
            calls_by_account[account.id] = calls_by_account.get(account.id, 0) + 1
            if account.id == bad_acc_id:
                raise PermanentGatewayError("PeerFloodError", code="peer_flood")
            return await super().perform_direct_service_action(
                account=account,
                recipient=recipient,
                operation_kind=operation_kind,
                auto_delete_seconds=auto_delete_seconds,
                premium_only=premium_only,
                before_action=before_action,
            )

    gateway = TrackingGateway()
    runner = CampaignRunner(db.session_factory, gateway, settings=settings)
    dm = DirectMessageService(db.session_factory, gateway, runner, settings, worker_id="test")
    try:
        async with db.session_factory() as session:
            bad = Account(label="bad", status=AccountStatus.ACTIVE, ownership_confirmed=True)
            good = Account(label="good", status=AccountStatus.ACTIVE, ownership_confirmed=True)
            sub_list = SubscriberList(
                name="Общая база подписчиков",
                member_count=4,
                username_count=4,
                status=SubscriberListStatus.READY,
            )
            subs = [
                Subscriber(telegram_user_id=40000 + i, username=f"sub_{i}") for i in range(4)
            ]
            session.add_all([bad, good, sub_list, *subs])
            await session.flush()
            for sub in subs:
                session.add(
                    SubscriberListMember(subscriber_list_id=sub_list.id, subscriber_id=sub.id)
                )
            await session.commit()
            bad_acc_id, good_acc_id, list_id = bad.id, good.id, sub_list.id

        camp = await dm.create_campaign(
            name="AutoDelete failfast",
            subscriber_list_id=list_id,
            segment=SubscriberSegment.ALL,
            recipient_limit=4,
            contact_cooldown_days=7,
            account_ids=[bad_acc_id, good_acc_id],
            operation_kind="auto_delete",
            auto_delete_seconds=86400,
        )
        launch = await dm.launch_campaign(camp.id, consent_confirmed=True)

        # Advance scheduled_for and per-account pacing so all tasks execute immediately in tests.
        from sqlalchemy import update as sa_update

        from proxima_traffic.models import DirectMessageTask

        for _ in range(10):
            async with db.session_factory() as session:
                await session.execute(
                    sa_update(DirectMessageTask)
                    .where(DirectMessageTask.launch_id == launch.id)
                    .values(scheduled_for=utc_now() - timedelta(seconds=10))
                )
                await session.execute(
                    sa_update(Account).values(next_send_at=None, cooldown_until=None)
                )
                await session.commit()
            if await dm.process_next() is None:
                break

        # Bad account must be called ONCE (not twice!); second task fails cleanly locally.
        assert calls_by_account.get(bad_acc_id) == 1
        assert calls_by_account.get(good_acc_id) == 2

        async with db.session_factory() as session:
            from proxima_traffic.models import DirectMessageTask

            tasks = list(
                await session.scalars(
                    select(DirectMessageTask)
                    .where(DirectMessageTask.launch_id == launch.id)
                    .order_by(DirectMessageTask.id.asc())
                )
            )
            bad_codes = [t.error_code for t in tasks if t.sender_account_id == bad_acc_id]
            assert "peer_flood" in bad_codes
            assert "service_sender_restricted" in bad_codes
    finally:
        await db.dispose()


async def test_service_action_normalizes_returned_username_lowercase(
    tmp_path, schema_template
) -> None:
    db = await _make_db(tmp_path, schema_template, "live_svc.db")
    settings = _live_settings(tmp_path)
    gateway = TelethonGateway(db.session_factory, settings)
    try:
        account = Account(
            id=1,
            label="live-1",
            status=AccountStatus.ACTIVE,
            telegram_user_id=777,
            authorized=True,
            session_encrypted="fake",
            api_id=12345,
            api_hash_encrypted="hash",
        )
        recipient = DirectRecipient(telegram_user_id=9100, username="Mixed_Case", access_hash=555)
        resolved_user = SimpleNamespace(
            id=9100,
            bot=False,
            deleted=False,
            access_hash=555,
            username="Mixed_Case",
            premium=False,
        )
        full_user = SimpleNamespace(
            full_user=SimpleNamespace(id=9100, ttl_period=86400, noforwards_my_enabled=False)
        )

        class FakeClient:
            get_me = AsyncMock(return_value=SimpleNamespace(id=777, bot=False, premium=False))
            get_entity = AsyncMock(return_value=resolved_user)
            get_input_entity = AsyncMock(
                return_value=telethon_types.InputPeerUser(9100, 555)
            )

            async def __call__(self, req):
                return full_user

        @asynccontextmanager
        async def noop_op(account_id):
            yield

        gateway._account_operation = noop_op  # type: ignore[method-assign]
        gateway._ensure_client = AsyncMock(return_value=FakeClient())  # type: ignore[method-assign]
        result = await gateway.perform_direct_service_action(
            account=account,
            recipient=recipient,
            operation_kind="auto_delete",
            auto_delete_seconds=86400,
            premium_only=False,
            before_action=AsyncMock(),
        )
        assert result.changed is False
        assert result.username == "mixed_case"
    finally:
        await db.dispose()


async def test_dm_and_invite_fast_eligibility_and_candidate_selection_parity(
    tmp_path, schema_template
) -> None:
    db = await _make_db(tmp_path, schema_template, "fast_parity.db")
    settings = Settings(dry_run=True, media_storage_path=str(tmp_path / "media"))
    gateway = DryRunGateway()
    runner = CampaignRunner(db.session_factory, gateway, settings=settings)
    dm = DirectMessageService(db.session_factory, gateway, runner, settings, worker_id="test")
    inv = SubscriberInviteService(db.session_factory, gateway, runner, settings, worker_id="test")
    now = utc_now()
    try:
        async with db.session_factory() as session:
            sub_list = SubscriberList(
                name="Общая база подписчиков",
                member_count=10,
                status=SubscriberListStatus.READY,
            )
            other_list = SubscriberList(
                name="Other", member_count=1, status=SubscriberListStatus.READY
            )
            session.add_all([sub_list, other_list])
            await session.flush()

            from proxima_traffic.models import DirectCampaign, SubscriberInviteCampaign

            dummy_dm_camp = DirectCampaign(
                name="DummyDM",
                subscriber_list_id=other_list.id,
                segment=SubscriberSegment.ALL,
                recipient_limit=1,
                contact_cooldown_days=30,
                primary_text="x",
            )
            dummy_inv_camp = SubscriberInviteCampaign(
                name="DummyInv",
                subscriber_list_id=other_list.id,
                destination_ref="@dummy",
                destination_key="username:dummy",
                segment=SubscriberSegment.ALL,
                recipient_limit=1,
                contact_cooldown_days=90,
            )
            session.add_all([dummy_dm_camp, dummy_inv_camp])
            await session.flush()
            dummy_dm_launch = DirectLaunch(
                campaign_id=dummy_dm_camp.id,
                subscriber_list_id=other_list.id,
                segment_snapshot=SubscriberSegment.ALL,
                recipient_limit_snapshot=1,
                contact_cooldown_days_snapshot=30,
                account_ids_snapshot_json="[]",
                primary_text_snapshot="x",
                consent_confirmed_at=now,
                status=DirectLaunchStatus.RUNNING,
                total_tasks=1,
            )
            dummy_inv_launch = SubscriberInviteLaunch(
                campaign_id=dummy_inv_camp.id,
                subscriber_list_id=other_list.id,
                destination_ref_snapshot="@dummy",
                destination_key_snapshot="username:dummy",
                segment_snapshot=SubscriberSegment.ALL,
                recipient_limit_snapshot=1,
                contact_cooldown_days_snapshot=90,
                account_ids_snapshot_json="[]",
                consent_confirmed_at=now,
                status=DirectLaunchStatus.RUNNING,
                total_tasks=1,
            )
            session.add_all([dummy_dm_launch, dummy_inv_launch])
            await session.flush()

            # 11 subscribers covering every filter, NULL is_premium & priority bucket:
            subs = [
                # 1: @username + never contacted + Premium (Priority 1)
                Subscriber(telegram_user_id=50001, username="p1_prem", is_premium=True),
                # 2: @username + old contact + Non-Premium (Priority 2)
                Subscriber(
                    telegram_user_id=50002,
                    username="p2_old",
                    is_premium=False,
                    last_contacted_at=now - timedelta(days=60),
                    last_invited_at=now - timedelta(days=120),
                    last_invite_attempt_at=now - timedelta(days=120),
                ),
                # 3: ID-only + never contacted + Premium (Priority 3)
                Subscriber(telegram_user_id=50003, username=None, is_premium=True),
                # 4: ID-only + old contact + Non-Premium (Priority 4)
                Subscriber(
                    telegram_user_id=50004,
                    username=None,
                    is_premium=False,
                    last_contacted_at=now - timedelta(days=60),
                    last_invited_at=now - timedelta(days=120),
                    last_invite_attempt_at=now - timedelta(days=120),
                ),
                # 5: Recently contacted (excluded by cooldown)
                Subscriber(
                    telegram_user_id=50005,
                    username="recent_u",
                    is_premium=True,
                    last_contacted_at=now - timedelta(days=2),
                    last_invited_at=now - timedelta(days=2),
                    last_invite_attempt_at=now - timedelta(days=2),
                ),
                # 6: Reserved by another launch
                Subscriber(
                    telegram_user_id=50006,
                    username="reserved_u",
                    is_premium=True,
                    reserved_direct_launch_id=dummy_dm_launch.id,
                    reserved_invite_launch_id=dummy_inv_launch.id,
                ),
                # 7: Blacklisted by Telegram ID
                Subscriber(telegram_user_id=50007, username="bl_id_u", is_premium=True),
                # 8: Blacklisted by @username (normalized lowercase)
                Subscriber(telegram_user_id=50008, username="bl_name", is_premium=False),
                # 9: Do not contact with is_premium=None (tests NULL-premium DNC exclusion!)
                Subscriber(
                    telegram_user_id=50009, username="dnc_u", is_premium=None, do_not_contact=True
                ),
                # 10: Quarantined for DM (still eligible for Invite!)
                Subscriber(
                    telegram_user_id=50010,
                    username="quar_u",
                    is_premium=False,
                    direct_quarantine_code="paid_message_required",
                ),
                # 11: Unknown Premium status (eligible for ALL, excluded from PREMIUM & NON_PREMIUM)
                Subscriber(telegram_user_id=50011, username="unknown_prem", is_premium=None),
            ]
            session.add_all(subs)
            await session.flush()
            for sub in subs:
                session.add(
                    SubscriberListMember(subscriber_list_id=sub_list.id, subscriber_id=sub.id)
                )
            sub_list.member_count = len(subs)
            sub_list.premium_count = sum(1 for s in subs if s.is_premium is True)
            sub_list.non_premium_count = sum(1 for s in subs if s.is_premium is False)
            sub_list.username_count = sum(1 for s in subs if s.username)
            stats = await session.get(SubscriberStats, 1)
            if stats is None:
                stats = SubscriberStats(id=1)
                session.add(stats)
            stats.subscriber_count = len(subs)
            stats.premium_count = sub_list.premium_count
            stats.username_count = sub_list.username_count
            session.add(MentionBlacklistEntry(telegram_user_id=50007, source="test"))
            session.add(MentionBlacklistUsernameEntry(username="bl_name", source="test"))
            await session.commit()
            list_id = sub_list.id
            total_subs = len(subs)

        async with db.session_factory() as session:
            dm_all = DirectCampaign(
                name="ParityDMAll",
                subscriber_list_id=list_id,
                segment=SubscriberSegment.ALL,
                recipient_limit=20,
                contact_cooldown_days=30,
                primary_text="hi",
                operation_kind="message",
            )
            dm_ad = DirectCampaign(
                name="ParityDMAD",
                subscriber_list_id=list_id,
                segment=SubscriberSegment.ALL,
                recipient_limit=20,
                contact_cooldown_days=30,
                primary_text="",
                operation_kind="auto_delete",
                auto_delete_seconds=86400,
            )
            dm_prem = DirectCampaign(
                name="ParityDMPrem",
                subscriber_list_id=list_id,
                segment=SubscriberSegment.PREMIUM,
                recipient_limit=20,
                contact_cooldown_days=30,
                primary_text="hi",
                operation_kind="message",
            )
            dm_non_prem = DirectCampaign(
                name="ParityDMNonPrem",
                subscriber_list_id=list_id,
                segment=SubscriberSegment.NON_PREMIUM,
                recipient_limit=20,
                contact_cooldown_days=30,
                primary_text="hi",
                operation_kind="message",
            )
            inv_all = SubscriberInviteCampaign(
                name="ParityInvAll",
                subscriber_list_id=list_id,
                destination_ref="@parity",
                destination_key="username:parity",
                segment=SubscriberSegment.ALL,
                recipient_limit=20,
                contact_cooldown_days=90,
            )
            inv_non_prem = SubscriberInviteCampaign(
                name="ParityInvNonPrem",
                subscriber_list_id=list_id,
                destination_ref="@parity2",
                destination_key="username:parity2",
                segment=SubscriberSegment.NON_PREMIUM,
                recipient_limit=20,
                contact_cooldown_days=90,
            )
            session.add_all([dm_all, dm_ad, dm_prem, dm_non_prem, inv_all, inv_non_prem])
            await session.flush()

            # Check 100% parity between _eligibility_counts_fast and brute-force _eligibility_counts
            # Tuple order for DM: (eligible, recent, reserved, base_username_count)
            for camp_obj, svc_act in (
                (dm_all, False),
                (dm_ad, True),
                (dm_prem, False),
                (dm_non_prem, False),
            ):
                fast_dm = await dm._eligibility_counts_fast(
                    session, camp_obj, list_count=total_subs, service_action=svc_act, now=now
                )
                slow_dm = await dm._eligibility_counts(session, camp_obj)
                assert fast_dm is not None
                assert fast_dm == slow_dm
                rec2, res2, _ = await dm._recent_and_reserved_counts(session, camp_obj, now=now)
                assert (rec2, res2) == (slow_dm[1], slow_dm[2])

            # DM ALL: eligible = {50001, 50002, 50003, 50004, 50011} -> 5; recent=1; reserved=1
            assert (await dm._eligibility_counts(session, dm_all))[:3] == (5, 1, 1)
            # DM NON_PREMIUM: eligible = {50002, 50004} (50011 is NULL is_premium -> excluded!)
            assert (await dm._eligibility_counts(session, dm_non_prem))[:3] == (2, 0, 0)

            # DM candidate ordering must be exact 4-phase priority:
            # P1 (@username + never): 50001, 50011
            # P2 (@username + old): 50002
            # P3 (ID-only + never): 50003
            # P4 (ID-only + old): 50004
            def _dm_conds(seg: SubscriberSegment) -> list[object]:
                return [
                    SubscriberListMember.subscriber_list_id == list_id,
                    Subscriber.do_not_contact.is_(False),
                    Subscriber.direct_quarantine_code.is_(None),
                    dm._segment_condition(seg),
                    ~subscriber_blacklisted_condition(),
                    Subscriber.reserved_direct_launch_id.is_(None),
                    or_(
                        Subscriber.last_contacted_at.is_(None),
                        Subscriber.last_contacted_at <= now - timedelta(days=30),
                    ),
                ]

            dm_ids = await dm._select_candidate_batch(
                session, conditions=_dm_conds(SubscriberSegment.ALL), limit=20, service_action=False
            )
            uid_rows = (
                await session.execute(select(Subscriber.id, Subscriber.telegram_user_id))
            ).all()
            uid_by_id = {int(row.id): int(row.telegram_user_id) for row in uid_rows}
            assert [uid_by_id[i] for i in dm_ids] == [50001, 50011, 50002, 50003, 50004]

            # DM PREMIUM: eligible = {50001, 50003}
            dm_prem_ids = await dm._select_candidate_batch(
                session,
                conditions=_dm_conds(SubscriberSegment.PREMIUM),
                limit=20,
                service_action=False,
            )
            assert [uid_by_id[i] for i in dm_prem_ids] == [50001, 50003]

            # Invites: check 100% parity for ALL and NON_PREMIUM
            for inv_camp in (inv_all, inv_non_prem):
                fast_inv = await inv._eligibility_counts_fast(
                    session, inv_camp, list_count=total_subs, now=now
                )
                slow_inv = await inv._eligibility_counts(session, inv_camp)
                assert fast_inv is not None
                assert fast_inv == slow_inv
                inv_rec2, inv_res2, _ = await inv._recent_and_reserved_counts(
                    session, inv_camp, now=now
                )
                assert (inv_rec2, inv_res2) == (slow_inv[1], slow_inv[2])

            # Invites ALL: eligible = {50001, 50010, 50011, 50002, 50003, 50004}
            assert await inv._eligibility_counts(session, inv_all) == (6, 1, 1)
            # Invites NON_PREMIUM: eligible = {50002, 50004, 50010} (50011 NULL excluded!)
            assert await inv._eligibility_counts(session, inv_non_prem) == (3, 0, 0)
            inv_conds = [
                SubscriberListMember.subscriber_list_id == list_id,
                Subscriber.do_not_contact.is_(False),
                inv._segment_condition(SubscriberSegment.ALL),
                ~subscriber_blacklisted_condition(),
                Subscriber.reserved_invite_launch_id.is_(None),
                or_(
                    Subscriber.last_invite_attempt_at.is_(None),
                    Subscriber.last_invite_attempt_at <= now - timedelta(days=90),
                ),
            ]
            inv_ids = await inv._select_candidate_batch(
                session,
                conditions=inv_conds,
                limit=20,
            )
            assert [uid_by_id[i] for i in inv_ids] == [50001, 50010, 50011, 50002, 50003, 50004]
    finally:
        await db.dispose()


async def test_saved_campaign_delete_archive_and_active_guard(
    tmp_path, schema_template
) -> None:
    db = await _make_db(tmp_path, schema_template, "camp_delete.db")
    settings = Settings(dry_run=True, media_storage_path=str(tmp_path / "media"))
    gateway = DryRunGateway()
    runner = CampaignRunner(db.session_factory, gateway, settings=settings)
    dm = DirectMessageService(db.session_factory, gateway, runner, settings, worker_id="test")
    inv = SubscriberInviteService(db.session_factory, gateway, runner, settings, worker_id="test")
    try:
        async with db.session_factory() as session:
            acc = Account(label="a1", status=AccountStatus.ACTIVE, ownership_confirmed=True)
            sub_list = SubscriberList(
                name="Общая база подписчиков",
                member_count=1,
                username_count=1,
                status=SubscriberListStatus.READY,
            )
            sub = Subscriber(telegram_user_id=60001, username="u1")
            session.add_all([acc, sub_list, sub])
            await session.flush()
            session.add(
                SubscriberListMember(subscriber_list_id=sub_list.id, subscriber_id=sub.id)
            )
            await session.commit()
            acc_id, list_id = acc.id, sub_list.id

        # 1. DM unused -> deleted
        dm_unused = await dm.create_campaign(
            name="DM Unused",
            subscriber_list_id=list_id,
            segment=SubscriberSegment.ALL,
            recipient_limit=1,
            contact_cooldown_days=30,
            account_ids=[acc_id],
            text="Hi",
        )
        assert await dm.delete_campaign(dm_unused.id) == "deleted"
        items, total = await dm.list_campaigns(0, 10)
        assert total == 0

        # 2. DM active launch -> blocked; after cancel -> archived & hidden
        dm_used = await dm.create_campaign(
            name="DM Used",
            subscriber_list_id=list_id,
            segment=SubscriberSegment.ALL,
            recipient_limit=1,
            contact_cooldown_days=30,
            account_ids=[acc_id],
            text="Hi",
        )
        dm_launch = await dm.launch_campaign(dm_used.id, consent_confirmed=True)
        with pytest.raises(ConflictError):
            await dm.delete_campaign(dm_used.id)
        await dm.cancel_launch(dm_launch.id)
        assert await dm.delete_campaign(dm_used.id) == "archived"
        items, total = await dm.list_campaigns(0, 10)
        assert total == 0
        async with db.session_factory() as session:
            assert await session.get(DirectLaunch, dm_launch.id) is not None

        # 3. Invite unused -> deleted; Invite used -> blocked when active, archived when cancelled
        inv_unused = await inv.create_campaign(
            name="Inv Unused",
            subscriber_list_id=list_id,
            destination_ref="@mygroup",
            segment=SubscriberSegment.ALL,
            recipient_limit=1,
            contact_cooldown_days=90,
            account_ids=[acc_id],
        )
        assert await inv.delete_campaign(inv_unused.id) == "deleted"
        inv_items, inv_total = await inv.list_campaigns(0, 10)
        assert inv_total == 0

        inv_used = await inv.create_campaign(
            name="Inv Used",
            subscriber_list_id=list_id,
            destination_ref="@mygroup",
            segment=SubscriberSegment.ALL,
            recipient_limit=1,
            contact_cooldown_days=90,
            account_ids=[acc_id],
        )
        inv_launch = await inv.launch_campaign(inv_used.id, consent_confirmed=True)
        with pytest.raises(ConflictError):
            await inv.delete_campaign(inv_used.id)
        await inv.cancel_launch(inv_launch.id)
        assert await inv.delete_campaign(inv_used.id) == "archived"
        inv_items, inv_total = await inv.list_campaigns(0, 10)
        assert inv_total == 0
        async with db.session_factory() as session:
            assert await session.get(SubscriberInviteLaunch, inv_launch.id) is not None
    finally:
        await db.dispose()


async def test_invite_idempotency_running_transition_cancel_reschedule_and_lease_fencing(
    tmp_path, schema_template
) -> None:
    db = await _make_db(tmp_path, schema_template, "inv_reliability.db")
    settings = Settings(dry_run=True, media_storage_path=str(tmp_path / "media"))
    gateway = DryRunGateway()
    runner = CampaignRunner(db.session_factory, gateway, settings=settings)
    inv = SubscriberInviteService(db.session_factory, gateway, runner, settings, worker_id="w1")
    try:
        async with db.session_factory() as session:
            acc = Account(label="a1", status=AccountStatus.ACTIVE, ownership_confirmed=True)
            sub_list = SubscriberList(
                name="Общая база подписчиков",
                member_count=2,
                username_count=2,
                status=SubscriberListStatus.READY,
            )
            s1 = Subscriber(telegram_user_id=70001, username="inv_u1")
            s2 = Subscriber(telegram_user_id=70002, username="inv_u2")
            session.add_all([acc, sub_list, s1, s2])
            await session.flush()
            session.add_all(
                [
                    SubscriberListMember(subscriber_list_id=sub_list.id, subscriber_id=s1.id),
                    SubscriberListMember(subscriber_list_id=sub_list.id, subscriber_id=s2.id),
                ]
            )
            await session.commit()
            acc_id, list_id = acc.id, sub_list.id

        camp = await inv.create_campaign(
            name="Inv Reliable",
            subscriber_list_id=list_id,
            destination_ref="@target_chan",
            segment=SubscriberSegment.ALL,
            recipient_limit=2,
            contact_cooldown_days=90,
            account_ids=[acc_id],
        )
        # 1. Request-key idempotency replays existing launch without duplicating tasks.
        l1 = await inv.launch_campaign(camp.id, consent_confirmed=True, request_key="inv:1:tok")
        l2 = await inv.launch_campaign(camp.id, consent_confirmed=True, request_key="inv:1:tok")
        assert l1.id == l2.id
        assert l1.status == DirectLaunchStatus.QUEUED

        # 2. _claim_next transitions launch QUEUED -> RUNNING and sets started_at.
        claimed = await inv._claim_next()
        assert claimed is not None
        async with db.session_factory() as session:
            reloaded = await session.get(SubscriberInviteLaunch, l1.id)
            assert reloaded is not None
            assert reloaded.status == DirectLaunchStatus.RUNNING
            assert reloaded.started_at is not None

        # 3. _reschedule_task respects launch.cancel_requested and releases subscriber reservation.
        async with db.session_factory() as session:
            reloaded = await session.get(SubscriberInviteLaunch, l1.id)
            assert reloaded is not None
            reloaded.cancel_requested = True
            await session.commit()
        await inv._reschedule_task(
            claimed.id,
            claimed.lease_token or "",
            scheduled_for=utc_now() + timedelta(seconds=60),
            error_code="account_pacing",
            error="wait",
            increment_attempt=False,
        )
        async with db.session_factory() as session:
            t1 = await session.get(SubscriberInviteTask, claimed.id)
            sub1 = await session.get(Subscriber, claimed.subscriber_id)
            assert t1 is not None and t1.status.value == "cancelled"
            assert sub1 is not None and sub1.reserved_invite_launch_id is None

        # 4. Expired lease fencing blocks stale worker from finalizing another claimed task.
        async with db.session_factory() as session:
            from sqlalchemy import update as sa_update

            reloaded = await session.get(SubscriberInviteLaunch, l1.id)
            assert reloaded is not None
            reloaded.cancel_requested = False
            reloaded.status = DirectLaunchStatus.RUNNING
            await session.execute(
                sa_update(SubscriberInviteTask)
                .where(SubscriberInviteTask.launch_id == l1.id)
                .values(scheduled_for=utc_now() - timedelta(seconds=10))
            )
            await session.commit()
        claimed2 = await inv._claim_next()
        assert claimed2 is not None
        async with db.session_factory() as session:
            t2 = await session.get(SubscriberInviteTask, claimed2.id)
            assert t2 is not None
            t2.lease_until = utc_now() - timedelta(seconds=5)
            await session.commit()
        with pytest.raises(ConflictError):
            await inv._finish_task(
                claimed2.id,
                claimed2.lease_token,
                status=DirectMessageTaskStatus.FAILED,
                error_code="late_write",
                error="should be rejected",
            )
    finally:
        await db.dispose()


async def test_invite_fail_launch_for_destination_releases_over_1000_subscribers(
    tmp_path, schema_template
) -> None:
    db = await _make_db(tmp_path, schema_template, "inv_bulk_fail.db")
    settings = Settings(dry_run=True, media_storage_path=str(tmp_path / "media"))
    gateway = DryRunGateway()
    runner = CampaignRunner(db.session_factory, gateway, settings=settings)
    inv = SubscriberInviteService(db.session_factory, gateway, runner, settings, worker_id="w1")
    try:
        async with db.session_factory() as session:
            acc = Account(label="a1", status=AccountStatus.ACTIVE, ownership_confirmed=True)
            sub_list = SubscriberList(
                name="Общая база подписчиков",
                member_count=1050,
                username_count=1050,
                status=SubscriberListStatus.READY,
            )
            session.add_all([acc, sub_list])
            await session.flush()
            subs = [
                Subscriber(telegram_user_id=80000 + i, username=f"bulk_{i}")
                for i in range(1050)
            ]
            session.add_all(subs)
            await session.flush()
            session.add_all(
                [
                    SubscriberListMember(subscriber_list_id=sub_list.id, subscriber_id=s.id)
                    for s in subs
                ]
            )
            await session.commit()
            acc_id, list_id = acc.id, sub_list.id

        camp = await inv.create_campaign(
            name="Inv 1050",
            subscriber_list_id=list_id,
            destination_ref="@bulk_target",
            segment=SubscriberSegment.ALL,
            recipient_limit=1050,
            contact_cooldown_days=90,
            account_ids=[acc_id],
        )
        launch = await inv.launch_campaign(camp.id, consent_confirmed=True)
        claimed = await inv._claim_next()
        assert claimed is not None

        # Must release all 1050 reservations via SQL subquery without hitting SQLite 999 limit.
        await inv._fail_launch_for_destination(
            claimed.id,
            claimed.lease_token or "",
            "destination_invalid",
            "Destination vanished",
        )
        async with db.session_factory() as session:
            still_reserved = int(
                await session.scalar(
                    select(func.count(Subscriber.id)).where(
                        Subscriber.reserved_invite_launch_id == launch.id
                    )
                )
                or 0
            )
            assert still_reserved == 0
            reloaded = await session.get(SubscriberInviteLaunch, launch.id)
            assert reloaded is not None and reloaded.status == DirectLaunchStatus.FAILED
    finally:
        await db.dispose()


async def test_invite_live_enforces_spambot_healthy_proxy_and_all_limit_cap(
    tmp_path, schema_template, monkeypatch
) -> None:
    db = await _make_db(tmp_path, schema_template, "inv_live_checks.db")
    settings = _live_settings(tmp_path, account_require_proxy=True)
    gateway = DryRunGateway()
    runner = CampaignRunner(db.session_factory, gateway, settings=settings)
    proxy_service = ProxyService(db.session_factory, settings)
    inv = SubscriberInviteService(
        db.session_factory,
        gateway,
        runner,
        settings,
        worker_id="w1",
        proxy_service=proxy_service,
    )
    try:
        async with db.session_factory() as session:
            proxy = ProxyEndpoint(
                label="p1",
                protocol=ProxyProtocol.SOCKS5,
                host="127.0.0.1",
                port=1080,
                fingerprint="socks5:127.0.0.1:1080",
                enabled=True,
                status=ProxyStatus.HEALTHY,
                last_checked_at=utc_now(),
            )
            session.add(proxy)
            await session.flush()
            restricted = Account(
                label="inv-restr",
                status=AccountStatus.ACTIVE,
                ownership_confirmed=True,
                authorized=True,
                session_encrypted="s1",
                api_id=12345,
                api_hash_encrypted="h1",
                spambot_status="active_restriction",
            )
            no_proxy = Account(
                label="inv-noproxy",
                status=AccountStatus.ACTIVE,
                ownership_confirmed=True,
                authorized=True,
                session_encrypted="s2",
                api_id=12345,
                api_hash_encrypted="h2",
                spambot_status="free",
            )
            sub_list = SubscriberList(
                name="Общая база подписчиков",
                member_count=1,
                username_count=1,
                status=SubscriberListStatus.READY,
            )
            sub = Subscriber(telegram_user_id=91001, username="target1")
            session.add_all([restricted, no_proxy, sub_list, sub])
            await session.flush()
            session.add(
                ProxyAssignment(
                    proxy_id=proxy.id,
                    assignment_key=f"account:{restricted.id}",
                    purpose="account",
                )
            )
            session.add(
                SubscriberListMember(subscriber_list_id=sub_list.id, subscriber_id=sub.id)
            )
            await session.commit()
            restricted_id, no_proxy_id, list_id = restricted.id, no_proxy.id, sub_list.id

        with pytest.raises(ConflictError):
            await inv.create_campaign(
                name="Inv restr",
                subscriber_list_id=list_id,
                destination_ref="@chan",
                segment=SubscriberSegment.ALL,
                recipient_limit=1,
                contact_cooldown_days=90,
                account_ids=[restricted_id],
            )

        no_proxy_camp = await inv.create_campaign(
            name="Inv noproxy",
            subscriber_list_id=list_id,
            destination_ref="@chan",
            segment=SubscriberSegment.ALL,
            recipient_limit=1,
            contact_cooldown_days=90,
            account_ids=[no_proxy_id],
        )
        with pytest.raises(ConflictError):
            await inv.launch_campaign(no_proxy_camp.id, consent_confirmed=True)

        # Test "все" limit cap on 1.96M base in bot handler.
        state = _make_fsm_state()
        await state.set_state(SubscriberInviteCreateState.limit)
        await state.update_data(subscriber_invite_list_id=list_id, subscriber_invite_segment="all")
        big_list = SimpleNamespace(
            member_count=1_957_629, premium_count=209_694, non_premium_count=1_747_935
        )
        fake_dm = SimpleNamespace(get_subscriber_list=AsyncMock(return_value=big_list))
        answer_mock = AsyncMock()
        monkeypatch.setattr(handlers, "answer_panel_input", answer_mock)
        await handlers.set_subscriber_invite_limit(
            SimpleNamespace(text="все"), state, fake_dm
        )
        data = await state.get_data()
        assert data["subscriber_invite_recipient_limit"] == 1_000_000
        assert await state.get_state() == SubscriberInviteCreateState.cooldown
    finally:
        await db.dispose()


async def test_story_segment_filtering_unchecked_progression_and_worker_guards(
    tmp_path, schema_template
) -> None:
    db = await _make_db(tmp_path, schema_template, "stories_upgrades.db")
    settings = Settings(dry_run=True, media_storage_path=str(tmp_path / "media"))
    gateway = DryRunGateway()
    tag_service = StoryTaggingService(db.session_factory, gateway, settings)
    view_service = StoryViewerService(db.session_factory, gateway, settings)
    try:
        async with db.session_factory() as session:
            acc = Account(label="s-acc", status=AccountStatus.ACTIVE, ownership_confirmed=True)
            sub_list = SubscriberList(
                name="Общая база подписчиков",
                member_count=4,
                premium_count=2,
                non_premium_count=2,
                username_count=4,
                status=SubscriberListStatus.READY,
            )
            subs = [
                Subscriber(telegram_user_id=95001, username="prem1", is_premium=True),
                Subscriber(telegram_user_id=95002, username="reg1", is_premium=False),
                Subscriber(telegram_user_id=95003, username="prem2", is_premium=True),
                Subscriber(telegram_user_id=95004, username="reg2", is_premium=False),
            ]
            session.add_all([acc, sub_list, *subs])
            await session.flush()
            for sub in subs:
                session.add(
                    SubscriberListMember(subscriber_list_id=sub_list.id, subscriber_id=sub.id)
                )
            await session.commit()
            acc_id, list_id = acc.id, sub_list.id
            prem1_id, prem2_id = subs[0].id, subs[2].id

        # 1. Story Tagging respects segment=PREMIUM
        tag_camp = await tag_service.create_campaign(
            name="Tag Prem",
            subscriber_list_id=list_id,
            segment=SubscriberSegment.PREMIUM,
            media_path="story.jpg",
            total_target_tags=5,
            account_ids=[acc_id],
            auto_start=False,
        )
        assert tag_camp.segment == SubscriberSegment.PREMIUM
        async with db.session_factory() as session:
            t_tasks = list(
                await session.scalars(
                    select(StoryTaggingTask).where(StoryTaggingTask.campaign_id == tag_camp.id)
                )
            )
            assert len(t_tasks) == 1
            assert t_tasks[0].tagged_usernames_json == '["prem1", "prem2"]'

        # 2. Story Viewer respects segment=PREMIUM + prioritize_unchecked progression
        vc1 = await view_service.create_campaign(
            name="View Prem 1",
            subscriber_list_id=list_id,
            segment=SubscriberSegment.PREMIUM,
            max_targets=1,
            prioritize_unchecked=True,
            account_ids=[acc_id],
            auto_start=False,
        )
        vc2 = await view_service.create_campaign(
            name="View Prem 2",
            subscriber_list_id=list_id,
            segment=SubscriberSegment.PREMIUM,
            max_targets=1,
            prioritize_unchecked=True,
            account_ids=[acc_id],
            auto_start=False,
        )
        vc3 = await view_service.create_campaign(
            name="View Prem 3 (fallback)",
            subscriber_list_id=list_id,
            segment=SubscriberSegment.PREMIUM,
            max_targets=1,
            prioritize_unchecked=True,
            account_ids=[acc_id],
            auto_start=False,
        )
        async with db.session_factory() as session:
            t1 = await session.scalar(
                select(StoryViewerTask).where(StoryViewerTask.campaign_id == vc1.id)
            )
            t2 = await session.scalar(
                select(StoryViewerTask).where(StoryViewerTask.campaign_id == vc2.id)
            )
            t3 = await session.scalar(
                select(StoryViewerTask).where(StoryViewerTask.campaign_id == vc3.id)
            )
            assert t1 is not None and t1.subscriber_id == prem1_id
            assert t2 is not None and t2.subscriber_id == prem2_id
            # All Premium targets checked -> clean fallback to first Premium target
            assert t3 is not None and t3.subscriber_id == prem1_id

        # 3. StoryWorker._claim respects Account.send_reservation_until
        await view_service.resume_campaign(vc1.id)
        async with db.session_factory() as session:
            a = await session.get(Account, acc_id)
            assert a is not None
            a.send_reservation_until = utc_now() + timedelta(seconds=60)
            await session.commit()
        worker = StoryViewerWorker(db.session_factory, gateway, settings)
        assert await worker._process_next_task() is False

        # 4. In live mode, StoryWorker skips SpamBot-restricted and missing-proxy accounts.
        live_settings = _live_settings(tmp_path, account_require_proxy=True)
        async with db.session_factory() as session:
            a = await session.get(Account, acc_id)
            assert a is not None
            a.send_reservation_until = None
            a.authorized = True
            a.session_encrypted = "live-session"
            a.api_id = 12345
            a.api_hash_encrypted = "live-hash"
            a.spambot_status = "active_restriction"
            await session.commit()
        live_worker = StoryViewerWorker(db.session_factory, gateway, live_settings)
        assert await live_worker._process_next_task() is False

        async with db.session_factory() as session:
            a = await session.get(Account, acc_id)
            assert a is not None
            a.spambot_status = "free"
            await session.commit()
        assert await live_worker._process_next_task() is False

        # Ensure StoryTaggingWorker also instantiates cleanly with live_settings.
        tag_worker = StoryTaggingWorker(db.session_factory, gateway, live_settings)
        assert await tag_worker._process_next_task() is False
    finally:
        await db.dispose()


async def test_story_ui_error_alerts_not_swallowed_and_custom_numeric_targets(
    monkeypatch,
) -> None:
    # 1. Story Tagging custom numeric total_tags input
    state = _make_fsm_state()
    await state.set_state(StoryTaggingCreateState.total_tags)
    answer_panel = AsyncMock()
    monkeypatch.setattr(story_tagging_ui, "answer_panel_input", answer_panel)
    await story_tagging_ui.process_story_total_text_input(
        SimpleNamespace(text="250"), state
    )
    assert (await state.get_data())["total_tags"] == 250
    assert await state.get_state() == StoryTaggingCreateState.cooldown

    # 2. Story Tagging acc_done with 0 selected accounts answers ONCE with show_alert=True
    await state.set_state(StoryTaggingCreateState.accounts)
    await state.update_data(selected_account_ids=[])
    cb_answers: list[tuple[tuple, dict]] = []

    async def fake_tag_answer(cb, text=None, *, show_alert=None):
        cb_answers.append(((text,), {"show_alert": show_alert}))
        return True

    monkeypatch.setattr(story_tagging_ui, "_safe_callback_answer", fake_tag_answer)
    fake_tag_svc = SimpleNamespace(
        list_available_accounts=AsyncMock(
            return_value=[SimpleNamespace(id=1, label="a1", phone="+1")]
        )
    )
    await story_tagging_ui.process_story_account_selection(
        SimpleNamespace(data="story:acc:done"), state, fake_tag_svc
    )
    assert len(cb_answers) == 1
    assert cb_answers[0][1]["show_alert"] is True

    # 3. Story Viewer custom numeric max_targets input
    v_state = _make_fsm_state()
    await v_state.set_state(StoryViewerCreateState.max_targets)
    v_answer_panel = AsyncMock()
    monkeypatch.setattr(story_viewer_ui, "answer_panel_input", v_answer_panel)
    fake_viewer = SimpleNamespace(
        list_available_accounts=AsyncMock(
            return_value=[SimpleNamespace(id=1, label="a1", phone="+1")]
        )
    )
    await story_viewer_ui.handle_story_viewer_targets_text_input(
        SimpleNamespace(text="333"), v_state, fake_viewer
    )
    assert (await v_state.get_data())["max_targets"] == 333
    assert await v_state.get_state() == StoryViewerCreateState.accounts

    # 4. Story Viewer acc:done with 0 selected accounts answers ONCE with show_alert=True
    await v_state.update_data(selected_account_ids=[])
    v_cb_answers: list[tuple[tuple, dict]] = []

    async def fake_view_answer(cb, text=None, *, show_alert=None):
        v_cb_answers.append(((text,), {"show_alert": show_alert}))
        return True

    monkeypatch.setattr(story_viewer_ui, "_safe_callback_answer", fake_view_answer)
    await story_viewer_ui.handle_story_viewer_acc_done(
        SimpleNamespace(data="story_view:acc:done"), v_state
    )
    assert len(v_cb_answers) == 1
    assert v_cb_answers[0][1]["show_alert"] is True
