"""Regressions from the repository audit, verified against the local implementation."""

import asyncio
from unittest.mock import AsyncMock

import httpx
import pytest
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError, OperationalError

from proxima_traffic.bot.error_handling import operator_error_message
from proxima_traffic.bot.renderers import launch_details_text
from proxima_traffic.bot.repository import AdminRepository
from proxima_traffic.direct_messages import DirectMessageService
from proxima_traffic.models import (
    Account,
    AccountStatus,
    AuditEvent,
    CampaignMode,
    CampaignRun,
    DirectCampaign,
    DirectLaunch,
    ProxyEndpoint,
    ProxyProtocol,
    ProxyStatus,
    RunStatus,
    StoryTaggingCampaign,
    StoryViewerCampaign,
    Subscriber,
    SubscriberInviteCampaign,
    SubscriberInviteLaunch,
    SubscriberList,
    SubscriberListMember,
    SubscriberListStatus,
    SubscriberSegment,
    utc_now,
)
from proxima_traffic.proxies import (
    ProxyCheckResult,
    ProxyService,
    _ProxyProbeResult,
    parse_proxy,
)
from proxima_traffic.services import ConflictError
from proxima_traffic.story_tagging import StoryTaggingWorker
from proxima_traffic.worker_supervision import WorkerSupervisor


@pytest.mark.parametrize("body, healthy", [
    ("<html>upstream error</html>", False),
    ('{"ip":"invalid-address"}', False),
    ('{"ip":"203.0.113.4"}', True),
    ("2001:db8::4", True),
])
async def test_http_proxy_health_requires_a_valid_ip(app, monkeypatch, body, healthy):
    class Client:
        def __init__(self, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

        async def get(self, url):
            return httpx.Response(200, text=body, request=httpx.Request("GET", url))

    monkeypatch.setattr("proxima_traffic.proxies.httpx.AsyncClient", Client)
    result = await app.state.proxy_service._probe_proxy_url("http://proxy.example:8080")
    assert result.healthy is healthy
    assert bool(result.observed_ip) is healthy


async def proxy_row(app, index=1):
    parsed = parse_proxy(f"http://route-{index}.example:8080")
    async with app.state.database.session_factory() as session:
        row = ProxyEndpoint(
            label=f"Route {index}", protocol=ProxyProtocol.HTTP,
            host=parsed.host, port=parsed.port, fingerprint=parsed.fingerprint,
        )
        session.add(row)
        await session.commit()
        return row.id


async def test_late_check_cannot_overwrite_a_newer_check_from_another_service(app, monkeypatch):
    older = app.state.proxy_service
    newer = ProxyService(app.state.database.session_factory, app.state.settings)
    proxy_id = await proxy_row(app)
    started, release = asyncio.Event(), asyncio.Event()

    async def slow_probe(url):
        started.set()
        await release.wait()
        return _ProxyProbeResult(True, 1, "203.0.113.1", None)

    monkeypatch.setattr(older, "_probe_proxy_url", slow_probe)
    monkeypatch.setattr(newer, "_probe_proxy_url", AsyncMock(
        return_value=_ProxyProbeResult(False, None, None, "Unavailable"),
    ))
    task = asyncio.create_task(older.check_proxy(proxy_id))
    await started.wait()
    try:
        await newer.check_proxy(proxy_id)
        release.set()
        with pytest.raises(ConflictError, match="изменились"):
            await task
        stored = (await older.get_proxy(proxy_id)).proxy
        assert stored.status == ProxyStatus.UNHEALTHY
        assert stored.success_count == 0 and stored.failure_count == 1
    finally:
        release.set()
        await asyncio.gather(task, return_exceptions=True)


async def test_check_observes_an_address_changed_and_restored_during_probe(app, monkeypatch):
    service = app.state.proxy_service
    proxy_id = await proxy_row(app)

    async def probe(url):
        await service.replace_proxy_url(proxy_id, "http://replacement.example:8080")
        await service.replace_proxy_url(proxy_id, "http://route-1.example:8080")
        return _ProxyProbeResult(True, 1, "203.0.113.1", None)

    monkeypatch.setattr(service, "_probe_proxy_url", probe)
    with pytest.raises(ConflictError, match="изменились"):
        await service.check_proxy(proxy_id)
    assert (await service.get_proxy(proxy_id)).proxy.status == ProxyStatus.UNKNOWN


async def test_replacement_probes_are_bounded_and_stop_after_finding_a_reserve(app, monkeypatch):
    service = app.state.proxy_service
    for index in range(25):
        await proxy_row(app, index)
    active, peak, checked = 0, 0, []

    async def check(proxy_id, *, actor):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        checked.append(proxy_id)
        try:
            await asyncio.sleep(0.01)
            return ProxyCheckResult(proxy_id, True, ProxyStatus.HEALTHY, 1, "203.0.113.1", None)
        finally:
            active -= 1

    monkeypatch.setattr(service, "_check_proxy_for_route", check)
    reserves = await service._verify_replacement_candidates(excluded_proxy_id=999, actor="test")
    assert len(reserves) == len(checked) == 10
    assert peak <= 10


async def test_replacement_probes_have_a_total_time_budget(app, monkeypatch):
    service = app.state.proxy_service
    service._settings = app.state.settings.model_copy(
        update={"proxy_check_timeout_seconds": 0.01},
    )
    await proxy_row(app)
    cancelled = asyncio.Event()

    async def stalled_check(proxy_id, *, actor):
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    monkeypatch.setattr(service, "_check_proxy_for_route", stalled_check)
    reserves = await asyncio.wait_for(
        service._verify_replacement_candidates(excluded_proxy_id=999, actor="test"), timeout=2,
    )
    assert reserves == () and cancelled.is_set()


@pytest.mark.parametrize("dependency", [
    "direct_campaign", "direct_launch", "invite_campaign", "invite_launch", "tagging", "viewing",
])
async def test_subscriber_list_dependencies_produce_a_domain_error(app, dependency):
    factory = app.state.database.session_factory
    service = DirectMessageService(
        factory, app.state.gateway, app.state.campaign_runner, app.state.settings,
        worker_id="audit-deletion",
    )
    async with factory() as session:
        audience = SubscriberList(name="Legacy audience", status=SubscriberListStatus.READY)
        other = SubscriberList(name="Other audience", status=SubscriberListStatus.READY)
        person = Subscriber(telegram_user_id=123456789)
        session.add_all([audience, other, person])
        await session.flush()
        session.add(SubscriberListMember(subscriber_list_id=audience.id, subscriber_id=person.id))
        if dependency == "direct_campaign":
            dependent = DirectCampaign(
                name="Direct", subscriber_list_id=audience.id, primary_text="Hello",
            )
        elif dependency == "direct_launch":
            campaign = DirectCampaign(name="Direct", subscriber_list_id=other.id, primary_text="Hi")
            session.add(campaign)
            await session.flush()
            dependent = DirectLaunch(
                campaign_id=campaign.id, subscriber_list_id=audience.id,
                segment_snapshot=SubscriberSegment.ALL, recipient_limit_snapshot=1,
                contact_cooldown_days_snapshot=30, account_ids_snapshot_json="[]",
                primary_text_snapshot="Hello", consent_confirmed_at=utc_now(),
            )
        elif dependency == "invite_campaign":
            dependent = SubscriberInviteCampaign(
                name="Invite", subscriber_list_id=audience.id,
                destination_ref="@owned_channel", destination_key="owned_channel",
            )
        elif dependency == "invite_launch":
            campaign = SubscriberInviteCampaign(
                name="Invite", subscriber_list_id=other.id,
                destination_ref="@owned_channel", destination_key="owned_channel",
            )
            session.add(campaign)
            await session.flush()
            dependent = SubscriberInviteLaunch(
                campaign_id=campaign.id, subscriber_list_id=audience.id,
                destination_ref_snapshot="@owned_channel", destination_key_snapshot="owned_channel",
                segment_snapshot=SubscriberSegment.ALL, recipient_limit_snapshot=1,
                contact_cooldown_days_snapshot=30, account_ids_snapshot_json="[]",
                consent_confirmed_at=utc_now(),
            )
        elif dependency == "tagging":
            dependent = StoryTaggingCampaign(
                name="Tagging", subscriber_list_id=audience.id, media_path="test.jpg",
            )
        else:
            dependent = StoryViewerCampaign(name="Viewer", subscriber_list_id=audience.id)
        session.add(dependent)
        await session.commit()
    with pytest.raises(ConflictError, match="используется"):
        await service.delete_subscriber_list(audience.id)
    async with factory() as session:
        assert await session.get(SubscriberList, audience.id) is not None
        assert await session.get(Subscriber, person.id) is not None
        assert await session.scalar(select(func.count()).select_from(SubscriberListMember)) == 1


def test_database_integrity_errors_are_not_reported_as_temporary_locking():
    integrity = IntegrityError("DELETE", {}, RuntimeError("private foreign key details"))
    text = operator_error_message(integrity)
    assert "связанными данными" in text
    assert "временно занята" not in text and "private" not in text
    locked = OperationalError("SELECT", {}, RuntimeError("database is locked"))
    assert "временно занята" in operator_error_message(locked)
    broken = OperationalError("SELECT", {}, RuntimeError("no such table: private"))
    assert "временно занята" not in operator_error_message(broken)
    assert "private" not in operator_error_message(broken)


async def test_story_worker_uses_the_shared_supervisor_and_can_restart(app, monkeypatch):
    supervisor = WorkerSupervisor(restart_delay_seconds=0.01)
    settings = app.state.settings.model_copy(update={"worker_enabled": True})
    worker = StoryTaggingWorker(
        app.state.database.session_factory, app.state.gateway, settings, supervisor=supervisor,
    )
    entered, release = asyncio.Event(), asyncio.Event()
    attempts = 0

    async def loop(reporter):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("unexpected worker exit")
        await reporter()
        entered.set()
        await release.wait()

    monkeypatch.setattr(worker, "_run_loop", loop)
    worker.start()
    try:
        await asyncio.wait_for(entered.wait(), timeout=1)
        health = supervisor.snapshots()
        assert len(health) == 1 and health[0].name == "story-tagging-1"
        assert health[0].state == "running" and health[0].restart_count == 1
        worker.stop()
        await worker.wait_stopped()
        worker.start()
        await asyncio.sleep(0)
        assert len(supervisor.snapshots()) == 1
        assert supervisor.snapshots()[0].state == "running"
    finally:
        release.set()
        worker.stop()
        await worker.wait_stopped()
        supervisor.stop()


async def test_indefinite_stream_keeps_the_success_and_explains_why_it_stopped(app):
    repository = AdminRepository(app.state.database.session_factory)
    account = await repository.create_account(
        label="Sender", telegram_user_id=9000001, ownership_confirmed=True,
    )
    target = await repository.create_target(chat_ref="@audit_room", title="Room")
    await repository.set_target_approval(target.id, True)
    campaign = await repository.create_campaign(
        name="Indefinite", mode=CampaignMode.BROADCAST, primary_account_id=account.id,
        target_id=target.id, target_list_id=None, primary_text="Post",
        smart_timer_mode=True, smart_duration_seconds=0, repeat_forever=True,
        smart_no_timer_interval_seconds=300,
    )
    runs = await app.state.run_queue.enqueue_campaign(campaign.id, "audit-no-sender")
    async with app.state.database.session_factory() as session:
        stored_account = await session.get(Account, account.id)
        stored_account.status = AccountStatus.DISABLED
        run = await session.get(CampaignRun, runs[0].id)
        run.status = RunStatus.SUCCEEDED
        run.primary_message_id = 100
        run.finished_at = utc_now()
        await app.state.campaign_runner._schedule_next_timer_repeat(
            session, run, campaign, account.id, target.id, utc_now(),
        )
        await session.commit()
        assert run.status == RunStatus.SUCCEEDED
        assert run.error_code == "repeat_stopped_no_sender"
        assert await session.scalar(select(func.count()).select_from(CampaignRun)) == 1
        assert await session.scalar(select(AuditEvent.id).where(
            AuditEvent.event_type == "run.timer_repeat_stopped",
        )) is not None
    view, stored_runs = await repository.get_launch(runs[0].id)
    report = launch_details_text(view, stored_runs)
    assert "Продолжение остановлено" in report and "Новых публикаций" in report
