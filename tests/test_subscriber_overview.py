from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

import proxima_traffic.subscriber_overview as overview
from proxima_traffic.bot import handlers
from proxima_traffic.bot.recipient_report_ui import recipient_report_text
from proxima_traffic.bot.repository import AdminRepository
from proxima_traffic.bot.subscriber_overview_ui import subscriber_overview_text
from proxima_traffic.models import (
    DirectCampaign,
    DirectLaunch,
    DirectLaunchStatus,
    DirectMessageTask,
    DirectMessageTaskStatus,
    Subscriber,
    SubscriberInviteCampaign,
    SubscriberInviteLaunch,
    SubscriberInviteTask,
    SubscriberList,
    SubscriberSegment,
)
from proxima_traffic.recipient_reports import (
    RecipientReportFilter,
    RecipientReportKind,
    list_recipient_report,
)
from proxima_traffic.subscriber_overview import OverviewMode

NOW = datetime(2026, 11, 19, 12, tzinfo=UTC)
Status = DirectMessageTaskStatus


@pytest.fixture
async def subscriber_launches(app, monkeypatch):
    monkeypatch.setattr(overview, "utc_now", lambda: NOW)
    sessions = app.state.database.session_factory
    async with sessions() as session:
        base = SubscriberList(name="Подписчики")
        people = [Subscriber(telegram_user_id=600001 + index) for index in range(7)]
        session.add_all([base, *people])
        await session.flush()
        direct = DirectCampaign(name="Сообщения", subscriber_list_id=base.id, primary_text="Test")
        invite = SubscriberInviteCampaign(
            name="Приглашение",
            subscriber_list_id=base.id,
            destination_ref="@owned_test",
            destination_key="owned_test",
        )
        session.add_all([direct, invite])
        await session.flush()

        async def launch(
            *,
            kind="message",
            days=0,
            simulated=False,
            queued=False,
            cancel=False,
            outcomes,
        ):
            shared = {
                "subscriber_list_id": base.id,
                "segment_snapshot": SubscriberSegment.ALL,
                "recipient_limit_snapshot": len(outcomes),
                "contact_cooldown_days_snapshot": 0,
                "account_ids_snapshot_json": "[]",
                "consent_confirmed_at": NOW,
                "created_at": NOW - timedelta(days=days),
                "simulated_snapshot": simulated,
                "status": DirectLaunchStatus.RUNNING if queued else DirectLaunchStatus.PARTIAL,
                "cancel_requested": cancel,
            }
            if kind == "invite":
                item = SubscriberInviteLaunch(
                    campaign_id=invite.id,
                    destination_ref_snapshot="@owned_test",
                    destination_key_snapshot="owned_test",
                    **shared,
                )
                task = SubscriberInviteTask
            else:
                item = DirectLaunch(
                    campaign_id=direct.id,
                    primary_text_snapshot="Test",
                    operation_kind_snapshot=kind,
                    **shared,
                )
                task = DirectMessageTask
            session.add(item)
            await session.flush()
            session.add_all(
                task(launch_id=item.id, subscriber_id=person.id, status=status, **fields)
                for person, (status, fields) in zip(people[: len(outcomes)], outcomes, strict=True)
            )
            return item.id

        direct_id = await launch(
            outcomes=[
                (Status.SUCCEEDED, {"external_message_id": 100}),
                (Status.SUCCEEDED, {}),
                (Status.FAILED, {"error_code": "delivery_unconfirmed"}),
                (Status.FAILED, {}),
                (Status.SKIPPED, {"error_code": "recipient_blacklisted"}),
                (Status.CANCELLED, {}),
            ]
        )
        timer_id = await launch(
            kind="auto_delete",
            outcomes=[
                (Status.SUCCEEDED, {"result_code": "service_change_confirmed"}),
                (
                    Status.SUCCEEDED,
                    {"result_code": "service_notification_confirmed", "external_message_id": 12},
                ),
                (Status.SUCCEEDED, {}),
                (Status.SKIPPED, {"error_code": "service_already_set"}),
            ],
        )
        invite_id = await launch(
            kind="invite",
            outcomes=[
                (Status.SUCCEEDED, {}),
                (Status.SUCCEEDED, {"already_participant": True}),
                (Status.FAILED, {"error_code": "invite_delivery_unconfirmed"}),
            ],
        )
        old_active = await launch(days=35, queued=True, outcomes=[(Status.QUEUED, {})])
        cancelling = await launch(
            days=34,
            queued=True,
            cancel=True,
            outcomes=[
                (Status.QUEUED, {}),
                (Status.RUNNING, {}),
            ],
        )
        await launch(days=3, outcomes=[(Status.SUCCEEDED, {"external_message_id": 101})])
        await launch(days=31, outcomes=[(Status.SUCCEEDED, {"external_message_id": 102})])
        await launch(simulated=True, outcomes=[(Status.SUCCEEDED, {})])
        await launch(simulated=None, outcomes=[(Status.SUCCEEDED, {})])
        await session.commit()
    return SimpleNamespace(
        repository=AdminRepository(sessions),
        sessions=sessions,
        direct_id=direct_id,
        timer_id=timer_id,
        invite_id=invite_id,
        old_active=old_active,
        cancelling=cancelling,
    )


async def test_overview_counts_current_queue_and_live_evidence(subscriber_launches):
    report = await subscriber_launches.repository.subscriber_overview(1, OverviewMode.LIVE)
    assert (report.queued, report.running) == (1, 1)
    assert [(item.launch_id, item.cancel_requested) for item in report.launches[:2]] == [
        (subscriber_launches.cancelling, True),
        (subscriber_launches.old_active, False),
    ]
    by_kind = {item.kind: item for item in report.outcomes}
    message, timer, invites = (by_kind[kind] for kind in ("message", "auto_delete", "invite"))
    assert (message.confirmed, message.uncertain, message.failed) == (1, 2, 1)
    assert (message.skipped, message.cancelled, message.finished) == (1, 1, 6)
    assert (timer.confirmed, timer.notifications, timer.unchanged, timer.uncertain) == (2, 1, 1, 1)
    assert (invites.confirmed, invites.unchanged, invites.uncertain) == (1, 1, 1)
    text = subscriber_overview_text(report)
    assert "новые участники <b>1</b> · уже участники 1" in text
    assert "сервисных уведомлений · 1" in text


async def test_overview_filters_launch_age_and_never_counts_simulation_as_live(subscriber_launches):
    repo = subscriber_launches.repository
    for period in (7, 30):
        report = await repo.subscriber_overview(period, OverviewMode.LIVE)
        assert next(item.confirmed for item in report.outcomes if item.kind == "message") == 2
    for mode, label in (
        (OverviewMode.SIMULATION, "прошли симуляцию"),
        (OverviewMode.LEGACY, "успешный статус"),
    ):
        report = await repo.subscriber_overview(7, mode)
        (item,) = report.outcomes
        assert item.confirmed == item.finished == 1
        assert report.queued == report.running == 0
        text = subscriber_overview_text(report)
        assert f"{label} <b>1</b>" in text
        assert "доставлено" not in text


async def test_overview_callback_opens_existing_launch_details(subscriber_launches, monkeypatch):
    edit = AsyncMock()
    monkeypatch.setattr(handlers, "_safe_callback_answer", AsyncMock())
    monkeypatch.setattr(handlers, "_edit_callback", edit)
    await handlers.open_subscriber_overview(
        SimpleNamespace(data="dm:overview:1:live"),
        subscriber_launches.repository,
    )
    assert "Результаты по базе" in edit.call_args.args[1]
    buttons = [button for row in edit.call_args.args[2].inline_keyboard for button in row]
    callbacks = {button.callback_data for button in buttons}
    assert {
        f"inv:launchview:{subscriber_launches.invite_id}:0",
        f"dm:launchview:{subscriber_launches.direct_id}:0",
        "dm:overview:1:sim",
        "dm:overview:30:live",
        "dm:lists:0",
    } <= callbacks
    assert all(len(value.encode()) <= 64 for value in callbacks)


async def test_recipient_report_uses_the_same_confirmation_rules_as_overview(subscriber_launches):
    report = await list_recipient_report(
        subscriber_launches.sessions,
        kind=RecipientReportKind.DIRECT,
        launch_id=subscriber_launches.direct_id,
    )
    assert report.total == 1 and report.items[0].external_message_id == 100
    history = await list_recipient_report(
        subscriber_launches.sessions,
        kind=RecipientReportKind.DIRECT,
        launch_id=subscriber_launches.direct_id,
        result_filter=RecipientReportFilter.ALL,
    )
    assert "подтверждение доставки не сохранено" in recipient_report_text(history)
    timer = await list_recipient_report(
        subscriber_launches.sessions,
        kind=RecipientReportKind.DIRECT,
        launch_id=subscriber_launches.timer_id,
    )
    assert timer.total == 2
    notices = await list_recipient_report(
        subscriber_launches.sessions,
        kind=RecipientReportKind.DIRECT,
        launch_id=subscriber_launches.timer_id,
        result_filter=RecipientReportFilter.SERVICE_NOTIFICATION,
    )
    assert notices.total == 1 and notices.items[0].external_message_id == 12
