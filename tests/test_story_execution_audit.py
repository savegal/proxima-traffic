"""Failure boundaries, durable history, Telegram receipts and explicit sender choice."""

import asyncio
import json
import sqlite3
from dataclasses import replace
from datetime import timedelta
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.fsm.storage.memory import MemoryStorage
from alembic import command
from alembic.config import Config
from PIL import Image
from sqlalchemy import func, select, update
from telethon import errors, functions, types
from test_story_quality import live_gateway, task_for
from test_story_quality import story_case as _story_case_fixture

from proxima_traffic.bot import story_tagging_ui
from proxima_traffic.bot.states import StoryTaggingCreateState
from proxima_traffic.bot.story_tagging_ui import story_tagging_home_text
from proxima_traffic.bot.story_ui import story_results_screen
from proxima_traffic.bot.story_viewer_ui import story_viewer_home_text
from proxima_traffic.config import get_settings
from proxima_traffic.content import store_media
from proxima_traffic.gateways import (
    PermanentGatewayError,
    StoryViewResult,
    TemporaryGatewayError,
)
from proxima_traffic.models import (
    Account,
    AuditEvent,
    StoryExecutionReceipt,
    StoryViewerRecord,
    Subscriber,
    ensure_utc,
    utc_now,
)
from proxima_traffic.story_runtime import recent_story_mentions
from proxima_traffic.story_viewer import StoryViewerService, StoryViewerWorker

story_case = _story_case_fixture


def intercept(gateway, transform):
    original = gateway._ensure_client.return_value

    class Client:
        def __getattr__(self, name):
            return getattr(original, name)

        async def __call__(self, request):
            return transform(request, await original(request))

    gateway._ensure_client.return_value = Client()


def photo(settings):
    data = BytesIO()
    Image.new("RGB", (640, 960), (50, 90, 120)).save(data, "JPEG")
    return store_media(settings, data.getvalue(), kind="photo", original_name="story.jpg")


async def publish(gateway, account, settings):
    return await gateway.publish_story(
        account=account, media_path=photo(settings).path, media_kind="photo", caption="Demo",
        tagged_subscribers=[Subscriber(id=1, telegram_user_id=5000, username="alice")],
        idempotency_key="receipt-test",
    )


@pytest.mark.parametrize("mode,code", [
    ("premium", "story_mentions_require_premium"),
    ("disabled", "story_mentions_disabled"),
    ("unexpected", "story_configuration_unavailable"),
])
async def test_story_entities_permission_is_checked_before_upload(tmp_path, mode, code):
    gateway, account, _, calls, settings = live_gateway(tmp_path)

    def transform(request, response):
        if isinstance(request, functions.help.GetAppConfigRequest):
            for pair in response.config.value:
                if pair.key == "stories_entities":
                    pair.value = types.JsonString(mode)
        return response

    intercept(gateway, transform)
    with pytest.raises((PermanentGatewayError, TemporaryGatewayError)) as captured:
        await publish(gateway, account, settings)
    assert captured.value.code == code
    assert not any(isinstance(call, functions.stories.SendStoryRequest) for call in calls)
    gateway._prepare_uploaded_media.assert_not_awaited()


@pytest.mark.parametrize("mutation", ["caption", "mentions", "public", "expired", "deleted"])
async def test_publication_requires_readback_of_exact_story_and_mentions(tmp_path, mutation):
    gateway, account, _, calls, settings = live_gateway(tmp_path)

    def transform(request, response):
        if isinstance(request, functions.stories.GetStoriesByIDRequest):
            story = response.stories[0]
            if mutation == "caption":
                story.caption = "another caption"
            elif mutation == "mentions":
                story.entities = []
            elif mutation == "public":
                story.public = False
            elif mutation == "expired":
                story.expire_date = utc_now() - timedelta(seconds=1)
            else:
                response.stories = [types.StoryItemDeleted(story.id)]
        return response

    intercept(gateway, transform)
    with pytest.raises(PermanentGatewayError) as captured:
        await publish(gateway, account, settings)
    assert captured.value.code == "delivery_unconfirmed"
    assert sum(isinstance(call, functions.stories.SendStoryRequest) for call in calls) == 1


async def test_empty_slots_are_not_reported_as_a_known_daily_limit(tmp_path):
    gateway, account, _, calls, settings = live_gateway(tmp_path)

    def transform(request, response):
        if isinstance(request, functions.stories.CanSendStoryRequest):
            response.count_remains = 0
        return response

    intercept(gateway, transform)
    with pytest.raises(TemporaryGatewayError) as captured:
        await publish(gateway, account, settings)
    assert captured.value.code == "story_slots_full"
    assert not any(isinstance(call, functions.stories.SendStoryRequest) for call in calls)


async def test_reaction_rpc_without_matching_readback_keeps_only_views(tmp_path):
    gateway, account, recipient, _, _ = live_gateway(tmp_path)

    def transform(request, response):
        if isinstance(request, functions.stories.GetStoriesByIDRequest):
            response.stories[0].sent_reaction = None
        return response

    intercept(gateway, transform)
    result = await gateway.view_peer_stories(account=account, recipient=recipient)
    assert result.stories_viewed == 3 and result.viewed_story_ids == (4, 5, 6)
    assert not result.reaction_sent
    assert result.error.code == "story_reaction_unconfirmed"


async def test_skipped_story_headers_are_loaded_before_viewing(tmp_path):
    gateway, account, recipient, calls, _ = live_gateway(tmp_path)

    def transform(request, response):
        if isinstance(request, functions.stories.GetPeerStoriesRequest):
            response.stories.stories = [types.StoryItemSkipped(
                id=7, date=utc_now(), expire_date=utc_now() + timedelta(hours=1)
            )]
        return response

    intercept(gateway, transform)
    result = await gateway.view_peer_stories(
        account=account, recipient=recipient, send_reaction=False
    )
    assert result.viewed_story_ids == (7,)
    assert any(isinstance(call, functions.stories.GetStoriesByIDRequest) for call in calls)


async def test_foreign_story_peer_is_rejected_before_mutation(tmp_path):
    gateway, account, recipient, calls, _ = live_gateway(tmp_path)

    def transform(request, response):
        if isinstance(request, functions.stories.GetPeerStoriesRequest):
            response.stories.peer = types.PeerUser(999)
        return response

    intercept(gateway, transform)
    with pytest.raises(PermanentGatewayError) as captured:
        await gateway.view_peer_stories(account=account, recipient=recipient)
    assert captured.value.code == "recipient_identity_mismatch"
    assert not any(isinstance(call, functions.stories.IncrementStoryViewsRequest) for call in calls)


async def test_request_key_is_atomic_and_rejects_changed_parameters(story_case):
    c = story_case
    first, second = await asyncio.gather(
        c.create(request_key="one-confirmation"), c.create(request_key="one-confirmation")
    )
    assert first.id == second.id
    with pytest.raises(ValueError, match="других параметров"):
        await c.create(name="Changed", request_key="one-confirmation")
    async with c.factory() as session:
        assert await session.scalar(select(func.count(c.Campaign.id))) == 1
        assert await session.scalar(select(func.count(AuditEvent.id)).where(
            AuditEvent.event_type == f"story_{'viewer' if c.viewing else 'tagging'}_created"
        )) == 1


async def test_preparation_lease_can_be_recovered_but_obsolete_owner_cannot_write(story_case):
    c = story_case
    campaign = await c.create()
    old_worker = c.worker()
    task, camp, link, account, _ = await old_worker._claim()
    async with c.factory() as session:
        await session.execute(update(c.Task).where(c.Task.id == task.id).values(
            lease_until=utc_now() - timedelta(seconds=1)
        ))
        await session.commit()
    assert await c.worker()._process_next_task()
    await old_worker._finish(task, camp, link, account, None, [], None)
    assert (await task_for(c, campaign.id)).status.value == "succeeded"


async def test_cancellation_before_dispatch_preserves_a_retryable_preparation(
    story_case, monkeypatch
):
    c = story_case
    campaign = await c.create()
    entered = asyncio.Event()

    async def prepare(**kwargs):
        entered.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(c.gateway, c.method, prepare)
    running = asyncio.create_task(c.worker()._process_next_task())
    await asyncio.wait_for(entered.wait(), 5)
    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await running
    task = await task_for(c, campaign.id)
    assert task.status.value == "queued" and task.dispatch_started_at is None
    assert task.error_code == "preparation_failed"


async def test_deleted_order_cannot_reset_sender_daily_quota(story_case):
    c = story_case
    first = await c.create(account_ids=[1], daily_limit_per_account=1)
    assert await c.worker()._process_next_task()
    assert await c.service.delete_campaign(first.id)
    second = await c.create(name="Second", account_ids=[1], daily_limit_per_account=1)
    assert not await c.worker()._process_next_task()
    task = await task_for(c, second.id)
    assert task.status.value == "queued"
    assert ensure_utc(task.scheduled_for) > utc_now()
    async with c.factory() as session:
        receipts = list(await session.scalars(select(StoryExecutionReceipt)))
        assert sum(receipt.quota_units for receipt in receipts) == 1


async def test_dashboard_separates_simulation_and_retains_deleted_order_history(story_case):
    c = story_case
    campaign = await c.create(account_ids=[1])
    await c.worker()._process_next_task()
    dashboard = await c.service.get_dashboard()
    assert (dashboard.live_views if c.viewing else dashboard.live_stories) == 0
    assert (dashboard.simulated_views if c.viewing else dashboard.simulated_stories) > 0
    assert await c.service.delete_campaign(campaign.id)
    after = await c.service.get_dashboard()
    assert (after.simulated_views if c.viewing else after.simulated_stories) == (
        dashboard.simulated_views if c.viewing else dashboard.simulated_stories
    )
    text = story_viewer_home_text(after) if c.viewing else story_tagging_home_text(after)
    assert "Симуляция" in text and "Старые результаты без режима" in text


@pytest.mark.parametrize("story_case", [True], indirect=True, ids=["viewer"])
async def test_confirmed_views_survive_order_deletion_for_deduplication(story_case, monkeypatch):
    c = story_case
    first = await c.create(account_ids=[1])
    await c.worker()._process_next_task()
    await c.service.delete_campaign(first.id)
    second = await c.create(name="Second", account_ids=[1])
    await c.worker()._process_next_task()
    task = await task_for(c, second.id)
    assert task.status.value == "skipped" and task.stories_viewed == 0
    assert task.error_code == "stories_already_viewed"
    async with c.factory() as session:
        assert await session.scalar(select(func.count(StoryViewerRecord.id))) == 0


@pytest.mark.parametrize("defect", ["recipient", "count", "duplicate", "zero", "reaction", "emoji"])
@pytest.mark.parametrize("story_case", [True], indirect=True, ids=["viewer"])
async def test_worker_rejects_inconsistent_view_receipts(story_case, monkeypatch, defect):
    c = story_case
    campaign = await c.create()

    async def incorrect(**kwargs):
        await kwargs["before_send"]()
        result = StoryViewResult(
            kwargs["recipient"].telegram_user_id, stories_found=2, stories_viewed=2,
            viewed_story_ids=(11, 12), simulated=True,
        )
        if defect == "recipient":
            return replace(result, telegram_user_id=999)
        if defect == "count":
            return replace(result, stories_viewed=3)
        if defect == "duplicate":
            return replace(result, viewed_story_ids=(11, 11))
        if defect == "zero":
            return replace(result, viewed_story_ids=(0, 12))
        if defect == "emoji":
            return replace(result, reaction_sent=True, reaction_emoji="BAD", reacted_story_id=12)
        return replace(result, reaction_sent=True, reaction_emoji="🔥", reacted_story_id=999)

    monkeypatch.setattr(c.gateway, c.method, incorrect)
    await c.worker()._process_next_task()
    task = await task_for(c, campaign.id)
    assert task.status.value == "failed" and task.error_code == "delivery_unconfirmed"
    assert task.stories_viewed == 0 and not task.reaction_sent
    async with c.factory() as session:
        assert await session.scalar(select(func.count(StoryViewerRecord.id))) == 0


async def test_unknown_readback_preserves_account_pause_and_reserved_quota(story_case, monkeypatch):
    c = story_case
    campaign = await c.create(account_ids=[1])

    async def uncertain(**kwargs):
        await kwargs["before_send"]()
        raise PermanentGatewayError("readback lost", code="delivery_unconfirmed") from (
            TemporaryGatewayError("wait", code="flood_wait", retry_after=3600)
        )

    monkeypatch.setattr(c.gateway, c.method, uncertain)
    await c.worker()._process_next_task()
    task = await task_for(c, campaign.id)
    assert task.status.value == "failed" and task.dispatch_started_at is not None
    async with c.factory() as session:
        account = await session.get(Account, 1)
        assert ensure_utc(account.cooldown_until) >= utc_now() + timedelta(seconds=3595)
        receipt = await session.scalar(select(StoryExecutionReceipt))
        assert receipt.quota_units >= 1 and receipt.confirmed_units == 0
    assert not await c.worker()._process_next_task()


async def test_missing_live_ownership_and_session_never_reach_gateway(story_case, monkeypatch):
    c = story_case
    campaign = await c.create()
    c.settings.dry_run = False
    async with c.factory() as session:
        row = await session.get(c.Campaign, campaign.id)
        row.simulated = False
        await session.commit()
    invoke = AsyncMock()
    monkeypatch.setattr(c.gateway, c.method, invoke)
    assert not await c.worker()._process_next_task()
    invoke.assert_not_awaited()
    async with c.factory() as session:
        row = await session.get(c.Campaign, campaign.id)
        assert row.status.value == "paused"
    assert await c.service.list_available_accounts() == []


async def test_story_results_are_read_only_mode_labelled_and_show_exact_ids(
    story_case, monkeypatch
):
    c = story_case
    campaign = await c.create()
    await c.worker()._process_next_task()
    invoke = AsyncMock()
    monkeypatch.setattr(c.gateway, c.method, invoke)
    report = await c.service.list_results(campaign.id, 999)
    text, menu = story_results_screen(report)
    assert report.total == 1 and report.page == 0
    assert "Симуляция" in text and "5000" in text and len(text) < 4096
    assert "К заказу" in str(menu)
    if c.viewing:
        assert report.items[0]["story_ids"] == [1, 2]
    else:
        assert report.items[0]["tagged"] == 1
    invoke.assert_not_awaited()


@pytest.mark.parametrize("story_case", [False], indirect=True, ids=["tagging"])
async def test_tagging_wizard_requires_explicit_senders_and_passes_them_to_service(
    story_case, monkeypatch
):
    c = story_case
    state = FSMContext(MemoryStorage(), StorageKey(bot_id=1, chat_id=2, user_id=2))
    await state.set_state(StoryTaggingCreateState.total_tags)
    await state.update_data(name="Order", list_id=1, media_path="test.jpg", tags_per_story=5)
    edit = AsyncMock()
    monkeypatch.setattr(story_tagging_ui, "_edit_screen", edit)
    monkeypatch.setattr(story_tagging_ui, "_safe_callback_answer", AsyncMock())
    callback = SimpleNamespace(data="story:total:50")
    await story_tagging_ui.process_story_total_choice(callback, state, c.service)
    assert await state.get_state() == StoryTaggingCreateState.cooldown.state
    callback.data = "story:repeat:7"
    await story_tagging_ui.process_story_repeat_choice(callback, state, c.service)
    assert await state.get_state() == StoryTaggingCreateState.accounts.state
    assert (await state.get_data())["selected_account_ids"] == []
    callback.data = "story:acc:toggle:1"
    await story_tagging_ui.process_story_account_selection(callback, state, c.service)
    callback.data = "story:acc:done"
    await story_tagging_ui.process_story_account_selection(callback, state, c.service)
    assert await state.get_state() == StoryTaggingCreateState.confirm.state
    result = await c.create()
    create = AsyncMock(return_value=result)
    monkeypatch.setattr(c.service, "create_campaign", create)
    await story_tagging_ui.process_story_launch(callback, state, c.service)
    assert create.call_args.kwargs["account_ids"] == [1]
    assert create.call_args.kwargs["request_key"]


async def test_migration_backfills_saved_results_without_inventing_their_mode(
    story_case, monkeypatch
):
    c = story_case
    campaign = await c.create()
    await c.worker()._process_next_task()
    url = c.factory.kw["bind"].url
    monkeypatch.setenv("PROXIMA_DATABASE_URL", str(url))
    get_settings.cache_clear()
    try:
        config = Config("alembic.ini")
        await asyncio.to_thread(command.downgrade, config, "0082_direct_service_evidence")
        table = "story_viewer_campaigns" if c.viewing else "story_tagging_campaigns"
        with sqlite3.connect(url.database) as connection:
            connection.execute(f"UPDATE {table} SET simulated=NULL WHERE id=?", (campaign.id,))
        await asyncio.to_thread(command.upgrade, config, "head")
        async with c.factory() as session:
            receipt = await session.scalar(select(StoryExecutionReceipt))
            assert receipt.simulated is None and receipt.confirmed_units > 0
            assert receipt.campaign_id == campaign.id
            assert await session.scalar(select(func.count(c.Task.id))) == 1
        dashboard = await c.service.get_dashboard()
        assert (dashboard.unknown_views if c.viewing else dashboard.unknown_stories) > 0
        assert (dashboard.live_views if c.viewing else dashboard.live_stories) == 0
    finally:
        get_settings.cache_clear()


@pytest.mark.parametrize("story_case", [False], indirect=True, ids=["tagging"])
async def test_repeat_mention_guard_survives_deletion_and_can_be_explicitly_disabled(story_case):
    c = story_case
    first = await c.create(account_ids=[1])
    await c.worker()._process_next_task()
    first_ids = json.loads((await task_for(c, first.id)).tagged_subscriber_ids_json)
    await c.service.delete_campaign(first.id)
    second = await c.create(name="Fresh audience", account_ids=[1])
    assert json.loads((await task_for(c, second.id)).tagged_subscriber_ids_json) != first_ids
    repeat = await c.create(name="Explicit repeat", account_ids=[1], contact_cooldown_days=0)
    assert json.loads((await task_for(c, repeat.id)).tagged_subscriber_ids_json) == first_ids
    async with c.factory() as session:
        # A simulated mention must not become a confirmed LIVE contact.
        assert list(await session.scalars(recent_story_mentions(False, 7))) == []
        assert list(await session.scalars(recent_story_mentions(True, 7))) == first_ids


@pytest.mark.parametrize("story_case", [False], indirect=True, ids=["tagging"])
async def test_parallel_orders_recheck_mentions_before_publication(story_case, monkeypatch):
    c = story_case
    first = await c.create(account_ids=[1])
    second = await c.create(name="Parallel", account_ids=[1])
    assert (await task_for(c, first.id)).tagged_subscriber_ids_json == (
        await task_for(c, second.id)
    ).tagged_subscriber_ids_json
    original = c.gateway.publish_story
    calls = AsyncMock(side_effect=original)
    monkeypatch.setattr(c.gateway, "publish_story", calls)
    await c.worker()._process_next_task()
    await c.worker()._process_next_task()
    task = await task_for(c, second.id)
    assert task.status.value == "skipped" and task.error_code == "recipient_excluded"
    assert calls.await_count == 1


@pytest.mark.parametrize("story_case", [False], indirect=True, ids=["tagging"])
async def test_unknown_mentions_get_a_nonzero_guard_without_becoming_successes(
    story_case, monkeypatch
):
    c = story_case
    first = await c.create(account_ids=[1], contact_cooldown_days=0)

    async def uncertain(**kwargs):
        await kwargs["before_send"]()
        raise PermanentGatewayError("unknown publication", code="delivery_unconfirmed")

    monkeypatch.setattr(c.gateway, "publish_story", uncertain)
    await c.worker()._process_next_task()
    first_ids = json.loads((await task_for(c, first.id)).tagged_subscriber_ids_json)
    second = await c.create(name="Next", account_ids=[2], contact_cooldown_days=0)
    assert json.loads((await task_for(c, second.id)).tagged_subscriber_ids_json) != first_ids
    dashboard = await c.service.get_dashboard()
    assert dashboard.simulated_tags == dashboard.live_tags == 0


@pytest.mark.parametrize("story_case", [False], indirect=True, ids=["tagging"])
async def test_posting_limit_does_not_block_viewing_on_the_same_account(story_case, monkeypatch):
    c = story_case
    campaign = await c.create(account_ids=[1])
    monkeypatch.setattr(c.gateway, "publish_story", AsyncMock(side_effect=TemporaryGatewayError(
        "weekly limit", code="story_weekly_limit_reached", retry_after=3600
    )))
    await c.worker()._process_next_task()
    assert (await task_for(c, campaign.id)).status.value == "queued"
    async with c.factory() as session:
        assert (await session.get(Account, 1)).cooldown_until is None
    viewer = StoryViewerService(c.factory, c.gateway, c.settings)
    view = await viewer.create_campaign(
        name="Independent viewing", subscriber_list_id=1, account_ids=[1], max_targets=1,
        delay_min_seconds=0, delay_max_seconds=0, auto_start=False,
    )
    worker = StoryViewerWorker(c.factory, c.gateway, c.settings)
    assert await worker._process_next_task()
    assert (await viewer.get_campaign(view.id)).stories_viewed == 2


@pytest.mark.parametrize("raw,code,minimum", [
    ("STORY_SEND_FLOOD_WEEKLY_120", "story_weekly_limit_reached", 120),
    ("STORY_SEND_FLOOD_MONTHLY_900", "story_monthly_limit_reached", 900),
    ("STORY_SEND_FLOOD_WEEKLY", "story_weekly_limit_reached", 3600),
    ("STORIES_TOO_MUCH", "story_slots_full", 300),
])
def test_story_limit_errors_keep_their_actual_scope(tmp_path, raw, code, minimum):
    gateway, _, _, _, _ = live_gateway(tmp_path)
    mapped = gateway._map_rpc_error(errors.BadRequestError(None, raw), context="send_story")
    assert mapped.code == code and mapped.retry_after >= minimum


async def test_false_view_acknowledgement_is_terminal_and_never_sends_a_reaction(tmp_path):
    gateway, account, recipient, calls, _ = live_gateway(tmp_path)

    def transform(request, response):
        return (
            False if isinstance(request, functions.stories.IncrementStoryViewsRequest) else response
        )

    intercept(gateway, transform)
    with pytest.raises(PermanentGatewayError) as captured:
        await gateway.view_peer_stories(account=account, recipient=recipient)
    assert captured.value.code == "delivery_unconfirmed"
    assert sum(
        isinstance(call, functions.stories.IncrementStoryViewsRequest) for call in calls
    ) == 1
    assert not any(isinstance(call, functions.stories.SendReactionRequest) for call in calls)


async def test_invalid_story_response_is_not_misreported_as_no_active_stories(tmp_path):
    gateway, account, recipient, calls, _ = live_gateway(tmp_path)

    def transform(request, response):
        return SimpleNamespace() if isinstance(request, functions.stories.GetPeerStoriesRequest) \
            else response

    intercept(gateway, transform)
    with pytest.raises(TemporaryGatewayError) as captured:
        await gateway.view_peer_stories(account=account, recipient=recipient)
    assert captured.value.code == "story_response_invalid"
    assert not any(isinstance(call, functions.stories.IncrementStoryViewsRequest) for call in calls)


async def test_wrong_result_mode_never_updates_mentions_views_or_success_counters(
    story_case, monkeypatch
):
    c = story_case
    campaign = await c.create()
    original = getattr(c.gateway, c.method)

    async def wrong_mode(**kwargs):
        result = await original(**kwargs)
        return replace(result, simulated=not result.simulated)

    monkeypatch.setattr(c.gateway, c.method, wrong_mode)
    await c.worker()._process_next_task()
    task = await task_for(c, campaign.id)
    assert task.status.value == "failed" and task.error_code == "execution_mode_changed"
    async with c.factory() as session:
        receipt = await session.scalar(select(StoryExecutionReceipt))
        assert receipt.confirmed_units == 0 and receipt.quota_units >= 1
        if c.viewing:
            assert task.stories_viewed == 0
            assert await session.scalar(select(func.count(StoryViewerRecord.id))) == 0
        else:
            from proxima_traffic.models import StoryTaggingMentionState

            assert await session.scalar(select(func.count(StoryTaggingMentionState.id))) == 0


@pytest.mark.parametrize("bad_result", [None, "wrong-type"])
async def test_missing_or_wrong_gateway_result_is_terminal_without_false_success(
    story_case, monkeypatch, bad_result
):
    c = story_case
    campaign = await c.create()

    async def incorrect(**kwargs):
        await kwargs["before_send"]()
        return bad_result

    calls = AsyncMock(side_effect=incorrect)
    monkeypatch.setattr(c.gateway, c.method, calls)
    await c.worker()._process_next_task()
    task = await task_for(c, campaign.id)
    assert task.status.value == "failed" and task.error_code == "delivery_unconfirmed"
    assert not await c.worker()._process_next_task()
    assert calls.await_count == 1


@pytest.mark.parametrize("viewing", [False, True], ids=["tagging", "viewer"])
async def test_blacklist_is_rechecked_after_preparation_before_first_mutation(tmp_path, viewing):
    gateway, account, recipient, calls, settings = live_gateway(tmp_path)
    gateway._ensure_profile_not_blacklisted = AsyncMock(side_effect=[
        None, PermanentGatewayError("new blacklist entry", code="recipient_blacklisted")
    ])
    with pytest.raises(PermanentGatewayError) as captured:
        if viewing:
            await gateway.view_peer_stories(account=account, recipient=recipient)
        else:
            await publish(gateway, account, settings)
    assert captured.value.code == "recipient_blacklisted"
    assert not any(isinstance(call, (
        functions.stories.SendStoryRequest, functions.stories.IncrementStoryViewsRequest
    )) for call in calls)
