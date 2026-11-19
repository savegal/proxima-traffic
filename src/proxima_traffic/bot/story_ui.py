"""Pagination for the story campaign wizards."""

from html import escape
from zoneinfo import ZoneInfo

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from proxima_traffic.config import get_settings
from proxima_traffic.models import ensure_utc, utc_now


def story_results_screen(report):
    prefix = "story_view" if report.kind == "viewer" else "story"
    lines = [
        f"<b>Результаты: {escape(report.campaign_name[:70])}</b>",
        story_mode_label(report.simulated, "LIVE · сохранённые результаты Telegram"),
        f"Заданий: {report.total:,} · страница {report.page + 1}/{report.pages}",
    ]
    labels = {"queued": "В очереди", "running": "Выполняется", "succeeded": "Подтверждено",
              "failed": "Ошибка", "skipped": "Пропущено", "cancelled": "Отменено"}
    for item in report.items:
        lines.extend(["", f"<b>Задание #{item['id']} · {labels[item['status']]}</b>"])
        sender = item["account_label"] or (
            f"аккаунт #{item['account_id']}" if item["account_id"] is not None
            else "ещё не назначен"
        )
        lines.append("Отправитель: " + escape(sender[:40]))
        if report.kind == "viewer":
            lines.append(f"Найдено {item['found']} · просмотров подтверждено {item['views']}")
            if item["story_ids"]:
                lines.append("ID историй: " + ", ".join(map(str, item["story_ids"][:20])))
            lines.append("Реакция: " + (escape(item["reaction"]) if item["reaction"]
                                       else "новая реакция не подтверждена"))
        else:
            lines.append(f"ID истории: {item['story_id'] or 'не подтверждён'}")
            if item["tagged"] is not None:
                lines.append(f"Подтверждённых отметок: {item['tagged']}")
            if item["story_url"]:
                lines.append(escape(item["story_url"]))
            lines.append(
                "Подтверждённые получатели:" if item["tagged"] is not None
                and item["status"] == "succeeded"
                else "Получатели задания; отметки не подтверждены:"
            )
        for user_id, username in item["profiles"]:
            lines.append(f"• {('@' + escape(username)) if username else 'без username'} · "
                         f"<code>{user_id}</code>")
        if item["error_code"]:
            lines.append("Причина: <code>" + escape(item["error_code"]) + "</code>")
        if item["error"]:
            lines.append(escape(item["error"][:180]))
    lines.extend([
        "", "Профили показаны по текущей базе. Сервис не проверяет push и внимание человека."
    ])
    nav = []
    if report.page:
        nav.append(InlineKeyboardButton(
            text="‹", callback_data=f"{prefix}:results:{report.campaign_id}:{report.page - 1}"
        ))
    if report.page + 1 < report.pages:
        nav.append(InlineKeyboardButton(
            text="›", callback_data=f"{prefix}:results:{report.campaign_id}:{report.page + 1}"
        ))
    rows = [nav] if nav else []
    rows.append([InlineKeyboardButton(
        text="К заказу", callback_data=f"{prefix}:view:{report.campaign_id}"
    )])
    return "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=rows)


def story_next_run_text(value) -> str:
    moment = ensure_utc(value)
    if moment is None or moment <= utc_now():
        return ""
    timezone = get_settings().timezone
    local = moment.astimezone(ZoneInfo(timezone))
    return f"Следующая проверка очереди: <b>{local:%d.%m.%Y %H:%M}</b> ({timezone})"


def story_mode_label(simulated: bool | None, live_label: str) -> str:
    if simulated is None:
        return "Режим старой кампании неизвестен; для продолжения создайте новую"
    return "Симуляция" if simulated else live_label


def add_story_pages(builder, page: int, total: int, prefix: str, size: int = 20) -> None:
    buttons = []
    if page > 0:
        buttons.append(InlineKeyboardButton(text="« Назад", callback_data=f"{prefix}:{page - 1}"))
    if (page + 1) * size < total:
        buttons.append(InlineKeyboardButton(text="Вперёд »", callback_data=f"{prefix}:{page + 1}"))
    if buttons:
        builder.row(*buttons)
