"""Telegram summary and drill-down links for subscriber launches."""

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from proxima_traffic.bot.ui import screen_title, themed_keyboard
from proxima_traffic.models import DirectLaunchStatus
from proxima_traffic.subscriber_overview import (
    OVERVIEW_DEFAULT_DAYS,
    OverviewMode,
    SubscriberOverview,
)

SUBSCRIBER_OVERVIEW_CALLBACK = f"dm:overview:{OVERVIEW_DEFAULT_DAYS}:{OverviewMode.LIVE}"

_PERIOD_LABELS = {1: "24 часа", 7: "7 дней", 30: "30 дней"}
_MODE_LABELS = {
    OverviewMode.LIVE: "Реальные",
    OverviewMode.SIMULATION: "Симуляции",
    OverviewMode.LEGACY: "Режим неизвестен",
}
_KIND_LABELS = {
    "message": "Личные сообщения",
    "auto_delete": "Автоудаление",
    "protect_content": "Запрет копирования",
    "invite": "Приглашения",
    "other": "Другие личные действия",
}
_KIND_SHORT_LABELS = {
    "message": "ЛС",
    "auto_delete": "Автоудаление",
    "protect_content": "Защита контента",
    "invite": "Инвайты",
    "other": "Действие",
}
_RESULT_LABELS = {
    "message": "доставлено",
    "auto_delete": "изменено",
    "protect_content": "изменено",
    "invite": "новые участники",
    "other": "подтверждено",
}
_LAUNCH_LABELS = {
    DirectLaunchStatus.QUEUED: "В очереди",
    DirectLaunchStatus.RUNNING: "В работе",
    DirectLaunchStatus.SUCCEEDED: "Завершён",
    DirectLaunchStatus.PARTIAL: "Частично",
    DirectLaunchStatus.FAILED: "Ошибка",
    DirectLaunchStatus.CANCELLED: "Остановлен",
}


def subscriber_overview_text(report: SubscriberOverview) -> str:
    lines = [
        screen_title("Результаты по базе", _MODE_LABELS[report.mode]),
        "",
        f"<b>Очередь сейчас</b> · ждут {report.queued:,} · выполняются {report.running:,}",
        "",
        f"<b>По запускам, созданным за последние {_PERIOD_LABELS[report.days]}</b>",
    ]
    if report.mode == OverviewMode.LEGACY:
        lines.append("Режим этих запусков в истории не сохранён.")
    if not report.outcomes:
        lines.append("Завершённых задач за этот период нет.")
    by_kind = {item.kind: item for item in report.outcomes}
    for kind, label in _KIND_LABELS.items():
        item = by_kind.get(kind)
        if item is None:
            continue
        success = {
            OverviewMode.LIVE: _RESULT_LABELS[kind],
            OverviewMode.SIMULATION: "прошли симуляцию",
            OverviewMode.LEGACY: "успешный статус",
        }[report.mode]
        metrics = [f"{success} <b>{item.confirmed:,}</b>"]
        if item.unchanged:
            unchanged = "уже участники" if kind == "invite" else "уже установлено"
            metrics.append(f"{unchanged} {item.unchanged:,}")
        for name, value in (
            ("без подтверждения", item.uncertain),
            ("ошибок", item.failed),
            ("пропущено", item.skipped),
            ("отменено", item.cancelled),
        ):
            if value:
                metrics.append(f"{name} {value:,}")
        lines.extend(("", f"<b>{label}</b>", " · ".join(metrics)))
        if (
            kind in {"auto_delete", "protect_content"}
            and item.confirmed
            and report.mode == OverviewMode.LIVE
        ):
            lines.append(f"Из них подтверждено сервисных уведомлений · {item.notifications:,}")
    if report.launches:
        lines.extend(("", "<b>Активные и последние запуски</b>"))
    return "\n".join(lines)


@themed_keyboard
def subscriber_overview_menu(report: SubscriberOverview) -> InlineKeyboardMarkup:
    periods = [
        InlineKeyboardButton(
            text=f"✓ {label}" if days == report.days else label,
            callback_data=f"dm:overview:{days}:{report.mode}",
        )
        for days, label in _PERIOD_LABELS.items()
    ]
    modes = [
        InlineKeyboardButton(
            text=f"✓ {label}" if mode == report.mode else label,
            callback_data=f"dm:overview:{report.days}:{mode}",
        )
        for mode, label in _MODE_LABELS.items()
    ]
    rows = [periods, modes]
    for launch in report.launches:
        prefix = "inv" if launch.kind == "invite" else "dm"
        status = _LAUNCH_LABELS[launch.status]
        if launch.cancel_requested and launch.status in {
            DirectLaunchStatus.QUEUED,
            DirectLaunchStatus.RUNNING,
        }:
            status = "Останавливается"
        kind = _KIND_SHORT_LABELS[launch.kind]
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"{status} · {kind} #{launch.launch_id} · {launch.name[:24]}",
                    callback_data=f"{prefix}:launchview:{launch.launch_id}:0",
                )
            ]
        )
    rows.extend(
        [
            [
                InlineKeyboardButton(text="Все ЛС и настройки", callback_data="dm:launches:0"),
                InlineKeyboardButton(text="Все приглашения", callback_data="inv:launches:0"),
            ],
            [
                InlineKeyboardButton(
                    text="↻ Обновить",
                    callback_data=f"dm:overview:{report.days}:{report.mode}",
                ),
                InlineKeyboardButton(text="‹ К базе", callback_data="dm:lists:0"),
            ],
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)
