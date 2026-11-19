"""Supported private-chat settings and pacing for service-action tasks."""

from random import SystemRandom

from proxima_traffic.models import Account, AccountStatus

DIRECT_SERVICE_ACTIONS = frozenset({"auto_delete", "protect_content"})
AUTO_DELETE_PERIODS = {0: "Выключить таймер", 86400: "1 день", 604800: "7 дней", 2592000: "30 дней"}
SPAMBOT_RESTRICTED_STATUSES = frozenset(
    {
        "active_restriction",
        "temporary_restriction",
        "permanent_restriction",
        "restriction_unclear",
    }
)


def account_has_spambot_restriction(account: Account) -> bool:
    return (account.spambot_status or "") in SPAMBOT_RESTRICTED_STATUSES


def service_sender_unavailable_reason(
    account: Account, operation_kind: str, *, live: bool
) -> str | None:
    """Local eligibility policy, not a promise that Telegram will accept the RPC."""
    if account.status != AccountStatus.ACTIVE or account.operator_paused:
        return "service_sender_unavailable"
    if live and account_has_spambot_restriction(account):
        return "service_sender_restricted"
    if live and operation_kind == "protect_content" and account.is_premium is False:
        return "service_sender_requires_premium"
    return None


def direct_sender_unavailable_reason(
    account: Account, operation_kind: str, *, live: bool
) -> str | None:
    """Local eligibility check for both service actions and ordinary DMs."""
    if operation_kind in DIRECT_SERVICE_ACTIONS:
        return service_sender_unavailable_reason(account, operation_kind, live=live)
    if account.status != AccountStatus.ACTIVE or account.operator_paused:
        return "sender_unavailable"
    if live and account_has_spambot_restriction(account):
        return "account_restricted"
    return None


def auto_delete_period_label(period: int) -> str:
    if period == 0:
        return "выключено"
    return AUTO_DELETE_PERIODS.get(period, f"{period} сек.")


def service_action_delay_seconds() -> float:
    return SystemRandom().uniform(60, 600)


def service_action_label(kind: str, period: int | None = None) -> str:
    if kind == "protect_content":
        return "Запретить копирование и пересылку"
    if kind == "auto_delete":
        return "Автоудаление: " + AUTO_DELETE_PERIODS.get(period, "неизвестный период")
    return "Личное сообщение"
