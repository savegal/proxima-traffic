"""Read-only overview of the existing personal-message and invitation queues."""

from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum

from sqlalchemy import case, false, func, literal, or_, select, text, union_all
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from proxima_traffic.direct_actions import DIRECT_SERVICE_ACTIONS
from proxima_traffic.direct_messages import DIRECT_UNCERTAIN_CODES
from proxima_traffic.models import (
    DirectCampaign,
    DirectLaunch,
    DirectLaunchStatus,
    DirectMessageTask,
    DirectMessageTaskStatus,
    SubscriberInviteCampaign,
    SubscriberInviteLaunch,
    SubscriberInviteTask,
    utc_now,
)
from proxima_traffic.recipient_reports import (
    direct_service_notification_evidence,
    direct_success_evidence,
)
from proxima_traffic.subscriber_invites import INVITE_UNCERTAIN_CODES

OVERVIEW_PERIODS = (1, 7, 30)
OVERVIEW_DEFAULT_DAYS = 7
_RECENT_LIMIT = 6
_ACTIVE_LAUNCHES = (DirectLaunchStatus.QUEUED, DirectLaunchStatus.RUNNING)


class OverviewMode(StrEnum):
    LIVE = "live"
    SIMULATION = "sim"
    LEGACY = "legacy"


@dataclass(frozen=True, slots=True)
class SubscriberOutcome:
    kind: str
    confirmed: int
    unchanged: int
    notifications: int
    uncertain: int
    failed: int
    skipped: int
    cancelled: int

    @property
    def finished(self) -> int:
        return (
            self.confirmed
            + self.unchanged
            + self.uncertain
            + self.failed
            + self.skipped
            + self.cancelled
        )


@dataclass(frozen=True, slots=True)
class SubscriberLaunch:
    kind: str
    launch_id: int
    name: str
    status: DirectLaunchStatus
    cancel_requested: bool


@dataclass(frozen=True, slots=True)
class SubscriberOverview:
    days: int
    mode: OverviewMode
    queued: int
    running: int
    outcomes: tuple[SubscriberOutcome, ...]
    launches: tuple[SubscriberLaunch, ...]


def _sources():
    direct_kind = case(
        (
            DirectLaunch.operation_kind_snapshot.in_(("message", *sorted(DIRECT_SERVICE_ACTIONS))),
            DirectLaunch.operation_kind_snapshot,
        ),
        else_="other",
    )
    return (
        (DirectLaunch, DirectMessageTask, DirectCampaign, direct_kind),
        (SubscriberInviteLaunch, SubscriberInviteTask, SubscriberInviteCampaign, literal("invite")),
    )


def _outcomes(launch, task, kind, cutoff, simulated):
    status = DirectMessageTaskStatus
    succeeded = task.status == status.SUCCEEDED
    skipped = task.status == status.SKIPPED
    failure = task.status == status.FAILED
    error_code = func.coalesce(task.error_code, "")
    if task is DirectMessageTask:
        service = kind.in_(DIRECT_SERVICE_ACTIONS)
        notifications = succeeded & direct_service_notification_evidence()
        unchanged = skipped & service & (error_code == "service_already_set")
        evidence = direct_success_evidence()
        uncertain_failure = error_code.in_(DIRECT_UNCERTAIN_CODES)
    else:
        notifications = false()
        unchanged = succeeded & task.already_participant.is_(True)
        evidence = task.already_participant.is_(False)
        uncertain_failure = error_code.in_(INVITE_UNCERTAIN_CODES)

    # Only live results require independent delivery evidence here. The test
    # and legacy screens label successful status separately from live delivery.
    supported = func.coalesce(evidence, False) if simulated is False else literal(True)
    confirmed = succeeded & ~unchanged & supported
    uncertain = (failure & uncertain_failure) | (succeeded & ~unchanged & ~supported)
    return (
        select(
            kind.label("kind"),
            func.count().filter(confirmed).label("confirmed"),
            func.count().filter(unchanged).label("unchanged"),
            func.count().filter(notifications).label("notifications"),
            func.count().filter(uncertain).label("uncertain"),
            func.count().filter(failure & ~uncertain_failure).label("failed"),
            func.count().filter(skipped & ~unchanged).label("skipped"),
            func.count().filter(task.status == status.CANCELLED).label("cancelled"),
        )
        .select_from(launch)
        .join(task, task.launch_id == launch.id)
        .where(launch.created_at >= cutoff, launch.simulated_snapshot.is_(simulated))
        .group_by(kind)
    )


async def load_subscriber_overview(
    sessions: async_sessionmaker[AsyncSession],
    days: int,
    mode: OverviewMode,
) -> SubscriberOverview:
    if days not in OVERVIEW_PERIODS:
        raise ValueError("Unsupported subscriber overview period")
    simulated = {
        OverviewMode.LIVE: False,
        OverviewMode.SIMULATION: True,
        OverviewMode.LEGACY: None,
    }[mode]
    cutoff = utc_now() - timedelta(days=days)
    summaries, queues, launches = [], [], []
    for launch, task, campaign, kind in _sources():
        mode_filter = launch.simulated_snapshot.is_(simulated)
        active = launch.status.in_(_ACTIVE_LAUNCHES)
        queued = task.status == DirectMessageTaskStatus.QUEUED
        running = task.status == DirectMessageTaskStatus.RUNNING
        summaries.append(_outcomes(launch, task, kind, cutoff, simulated))
        queues.append(
            select(
                func.count().filter(queued & launch.cancel_requested.is_(False)).label("queued"),
                func.count().filter(running).label("running"),
            )
            .select_from(launch)
            .join(task, task.launch_id == launch.id)
            .where(mode_filter, active, queued | running)
        )
        launches.append(
            select(
                kind.label("kind"),
                launch.id.label("launch_id"),
                campaign.name,
                launch.status,
                launch.cancel_requested,
                launch.created_at,
                case((active, 1), else_=0).label("active"),
            )
            .select_from(launch)
            .join(campaign, campaign.id == launch.campaign_id)
            .where(mode_filter, or_(active, launch.created_at >= cutoff))
        )
    queue = union_all(*queues).subquery()
    recent = union_all(*launches).subquery()
    async with sessions() as session:
        # A read transaction keeps the queue and results on the same SQLite snapshot.
        await session.execute(text("BEGIN"))
        queued, running = (
            await session.execute(select(func.sum(queue.c.queued), func.sum(queue.c.running)))
        ).one()
        outcomes = [SubscriberOutcome(*row) for row in await session.execute(union_all(*summaries))]
        latest = await session.execute(
            select(
                recent.c.kind,
                recent.c.launch_id,
                recent.c.name,
                recent.c.status,
                recent.c.cancel_requested,
            )
            .order_by(
                recent.c.active.desc(),
                recent.c.created_at.desc(),
                recent.c.launch_id.desc(),
                recent.c.kind,
            )
            .limit(_RECENT_LIMIT)
        )
        return SubscriberOverview(
            days,
            mode,
            int(queued or 0),
            int(running or 0),
            tuple(outcome for outcome in outcomes if outcome.finished),
            tuple(SubscriberLaunch(*row) for row in latest),
        )
