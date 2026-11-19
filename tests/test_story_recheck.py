"""Day boundaries, imported identities and legacy evidence in both story orders."""

import asyncio
import json
import sqlite3
from datetime import UTC, datetime, timedelta

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import select
from test_story_quality import story_case as _story_case_fixture

from proxima_traffic.config import get_settings
from proxima_traffic.gateways import PermanentGatewayError, StoryViewResult
from proxima_traffic.models import (
    Account,
    AccountStatus,
    StoryExecutionReceipt,
    StoryTaggingAccount,
    StoryViewerAccount,
    Subscriber,
    SubscriberListMember,
    ensure_utc,
)

story_case = _story_case_fixture


async def test_completion_after_midnight_does_not_spend_the_next_days_quota(
    story_case, monkeypatch
):
    c = story_case
    before = datetime(2030, 1, 1, 23, 59, 59, tzinfo=UTC)
    after = before + timedelta(seconds=6)
    monkeypatch.setattr("proxima_traffic.story_runtime.utc_now", lambda: before)
    campaign = await c.create(account_ids=[1], daily_limit_per_account=3)
    Link = StoryViewerAccount if c.viewing else StoryTaggingAccount
    async with c.factory() as session:
        link = await session.scalar(select(Link).where(Link.campaign_id == campaign.id))
        if c.viewing:
            link.views_today = 2
            link.last_view_at = before - timedelta(hours=1)
        else:
            link.stories_today = 2
            link.last_story_at = before - timedelta(hours=1)
        await session.commit()
    worker = c.worker()
    claimed = await worker._claim()
    assert claimed is not None
    result, subscribers = await worker._execute(*claimed)
    monkeypatch.setattr("proxima_traffic.story_runtime.utc_now", lambda: after)
    await worker._finish(*claimed[:4], result, subscribers, None)
    async with c.factory() as session:
        link = await session.scalar(select(Link).where(Link.campaign_id == campaign.id))
        assert ensure_utc(link.last_view_at if c.viewing else link.last_story_at) == before
        assert (link.views_today if c.viewing else link.stories_today) == 3
        receipt = await session.scalar(select(StoryExecutionReceipt))
        assert ensure_utc(receipt.created_at) == before
    await c.create(name="Next day", account_ids=[1], daily_limit_per_account=3)
    assert await worker._claim() is not None


@pytest.mark.parametrize("story_case", [True], indirect=True, ids=["viewing"])
async def test_empty_view_result_does_not_move_old_counters_to_the_next_day(
    story_case, monkeypatch
):
    c = story_case
    before = datetime(2030, 1, 1, 23, 59, 59, tzinfo=UTC)
    monkeypatch.setattr("proxima_traffic.story_runtime.utc_now", lambda: before)
    campaign = await c.create(account_ids=[1], daily_limit_per_account=3)
    async with c.factory() as session:
        link = await session.scalar(select(StoryViewerAccount).where(
            StoryViewerAccount.campaign_id == campaign.id
        ))
        link.views_today = 2
        link.reactions_today = 1
        link.last_view_at = before - timedelta(hours=1)
        await session.commit()

    async def no_new_views(**kwargs):
        await kwargs["before_send"]()
        return StoryViewResult(
            telegram_user_id=5000, stories_found=2, stories_viewed=0,
            reaction_sent=False, has_active_stories=True, simulated=True,
        )

    monkeypatch.setattr(c.gateway, c.method, no_new_views)
    worker = c.worker()
    claimed = await worker._claim()
    result, subscribers = await worker._execute(*claimed)
    monkeypatch.setattr(
        "proxima_traffic.story_runtime.utc_now", lambda: before + timedelta(seconds=6)
    )
    await worker._finish(*claimed[:4], result, subscribers, None)
    async with c.factory() as session:
        link = await session.scalar(select(StoryViewerAccount).where(
            StoryViewerAccount.campaign_id == campaign.id
        ))
        assert ensure_utc(link.last_view_at) == before - timedelta(hours=1)
        assert (link.views_today, link.reactions_today) == (2, 1)
    await c.create(name="Next day", account_ids=[1], daily_limit_per_account=2)
    assert await worker._claim() is not None


@pytest.mark.parametrize("same_sender", [True, False], ids=["same-identity", "other-identity"])
async def test_quota_follows_telegram_sender_identity_after_reimport(story_case, same_sender):
    c = story_case
    async with c.factory() as session:
        (await session.get(Account, 1)).telegram_user_id = 11001
        await session.commit()
    await c.create(account_ids=[1], daily_limit_per_account=1)
    assert await c.worker()._process_next_task()
    async with c.factory() as session:
        await session.delete(await session.get(Account, 1))
        await session.flush()
        sender = Account(
            label="Reimported", status=AccountStatus.ACTIVE,
            telegram_user_id=11001 if same_sender else 11002,
        )
        session.add(sender)
        await session.commit()
        sender_id = sender.id
        assert sender_id != 1
        receipt = await session.scalar(select(StoryExecutionReceipt))
        assert receipt.account_id is None and receipt.sender_telegram_user_id == 11001
    await c.create(name="Reimport", account_ids=[sender_id], daily_limit_per_account=1)
    claimed = await c.worker()._claim()
    assert (claimed is None) is same_sender


@pytest.mark.parametrize("story_case", [True], indirect=True, ids=["viewing"])
@pytest.mark.parametrize("same_sender", [True, False], ids=["same-identity", "other-identity"])
async def test_seen_story_ids_follow_sender_identity_after_reimport(story_case, same_sender):
    c = story_case
    async with c.factory() as session:
        (await session.get(Account, 1)).telegram_user_id = 11001
        await session.commit()
    await c.create(account_ids=[1], daily_limit_per_account=100)
    assert await c.worker()._process_next_task()
    async with c.factory() as session:
        await session.delete(await session.get(Account, 1))
        await session.flush()
        sender = Account(
            label="Reimported", status=AccountStatus.ACTIVE,
            telegram_user_id=11001 if same_sender else 11002,
        )
        session.add(sender)
        await session.commit()
        sender_id = sender.id
    campaign = await c.create(
        name="Reimport", account_ids=[sender_id], daily_limit_per_account=100
    )
    assert await c.worker()._process_next_task()
    page = await c.service.list_results(campaign.id)
    assert page.items[0]["views"] == (0 if same_sender else 2)
    assert page.items[0]["status"] == ("skipped" if same_sender else "succeeded")


@pytest.mark.parametrize("same_recipient", [True, False], ids=["same-recipient", "other-recipient"])
async def test_repeat_protection_survives_recipient_removal_and_reimport(
    story_case, same_recipient
):
    c = story_case
    options = {} if c.viewing else {"contact_cooldown_days": 7}
    campaign = await c.create(account_ids=[1], **options)
    assert await c.worker()._process_next_task()
    assert await c.service.delete_campaign(campaign.id)
    async with c.factory() as session:
        await session.delete(await session.get(Subscriber, 1))
        for sub in await session.scalars(select(Subscriber)):
            sub.do_not_contact = True
        replacement = Subscriber(
            telegram_user_id=5000 if same_recipient else 9000, username="Reimported"
        )
        session.add(replacement)
        await session.flush()
        assert replacement.id != 1
        session.add(SubscriberListMember(subscriber_list_id=1, subscriber_id=replacement.id))
        await session.commit()
    if not c.viewing and same_recipient:
        with pytest.raises(ValueError, match="не найдено"):
            await c.create(name="Reimport", account_ids=[1], **options)
        return
    campaign = await c.create(name="Reimport", account_ids=[1], **options)
    assert await c.worker()._process_next_task()
    page = await c.service.list_results(campaign.id)
    if c.viewing:
        assert page.items[0]["views"] == (0 if same_recipient else 2)
    else:
        assert page.items[0]["tagged"] == 1


async def test_sender_migration_backfills_only_known_identity_and_keeps_legacy_reports(
    story_case, monkeypatch
):
    c = story_case
    async with c.factory() as session:
        (await session.get(Account, 1)).telegram_user_id = 11001
        await session.commit()
    campaign = await c.create(account_ids=[1])
    assert await c.worker()._process_next_task()
    url = c.factory.kw["bind"].url
    monkeypatch.setenv("PROXIMA_DATABASE_URL", str(url))
    get_settings.cache_clear()
    try:
        config = Config("alembic.ini")
        await asyncio.to_thread(command.downgrade, config, "0082_direct_service_evidence")
        await asyncio.to_thread(command.upgrade, config, "head")
        async with c.factory() as session:
            receipt = await session.scalar(select(StoryExecutionReceipt))
            assert receipt.sender_telegram_user_id == 11001
            assert receipt.receipt_key.startswith("legacy:")
        page = await c.service.list_results(campaign.id)
        if c.viewing:
            assert page.items[0]["story_ids"] == [1, 2]
            assert receipt.telegram_user_id == 5000
        else:
            assert page.items[0]["tagged"] == 1
            assert json.loads(receipt.tagged_telegram_user_ids_json) == [5000]
        await asyncio.to_thread(command.downgrade, config, "0083_story_execution_evidence")
        with sqlite3.connect(url.database) as connection:
            connection.execute("UPDATE story_execution_receipts SET account_id=NULL")
        await asyncio.to_thread(command.upgrade, config, "head")
        async with c.factory() as session:
            receipt = await session.scalar(select(StoryExecutionReceipt))
            assert receipt.sender_telegram_user_id is None
    finally:
        get_settings.cache_clear()


async def test_legacy_receipt_is_not_attached_to_a_different_task(story_case):
    c = story_case
    campaign = await c.create(account_ids=[1])
    assert await c.worker()._process_next_task()
    async with c.factory() as session:
        receipt = await session.scalar(select(StoryExecutionReceipt))
        receipt.receipt_key = f"legacy:{receipt.kind}:{receipt.task_id}"
        receipt.created_at -= timedelta(seconds=1)
        await session.commit()
    page = await c.service.list_results(campaign.id)
    assert page.items[0]["story_ids"] == []
    assert page.items[0]["tagged"] is None


@pytest.mark.parametrize("story_case", [False], indirect=True, ids=["tagging"])
async def test_uncertain_mentions_protect_reimported_recipients_even_with_zero_repeat_days(
    story_case, monkeypatch
):
    c = story_case

    async def unknown_publication(**kwargs):
        await kwargs["before_send"]()
        raise PermanentGatewayError("Lost confirmation", code="delivery_unconfirmed")

    monkeypatch.setattr(c.gateway, c.method, unknown_publication)
    campaign = await c.create(account_ids=[1], contact_cooldown_days=0)
    assert await c.worker()._process_next_task()
    assert await c.service.delete_campaign(campaign.id)
    async with c.factory() as session:
        receipt = await session.scalar(select(StoryExecutionReceipt))
        assert receipt.confirmed_units == 0 and receipt.quota_units == 1
        assert json.loads(receipt.requested_telegram_user_ids_json) == [5000]
        await session.delete(await session.get(Subscriber, 1))
        for sub in await session.scalars(select(Subscriber)):
            sub.do_not_contact = True
        replacement = Subscriber(telegram_user_id=5000, username="Reimported")
        session.add(replacement)
        await session.flush()
        session.add(SubscriberListMember(subscriber_list_id=1, subscriber_id=replacement.id))
        await session.commit()
    with pytest.raises(ValueError, match="не найдено"):
        await c.create(name="Reimport", account_ids=[1], contact_cooldown_days=0)
