from __future__ import annotations

from uuid import uuid4

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup
from aiogram.utils.keyboard import InlineKeyboardBuilder

from proxima_traffic.account_state import ACCOUNT_PROTECTED_PAUSE_REASONS
from proxima_traffic.bot.repository import (
    TARGET_FILTER_LABELS,
    AccountGroupView,
    AccountListFilter,
    LaunchView,
    Page,
    TargetListView,
)
from proxima_traffic.bot.target_ui import target_status_icon
from proxima_traffic.bot.ui import themed_keyboard
from proxima_traffic.content import (
    MAX_ALBUM_ITEMS,
    MAX_CONTENT_VARIANTS,
    BroadcastContentVariant,
)
from proxima_traffic.models import (
    Account,
    Campaign,
    CampaignMode,
    CampaignRun,
    MessageTemplate,
    ProxyGroup,
    RunStatus,
    Target,
    ensure_utc,
    utc_now,
)
from proxima_traffic.proxies import ProxyPage, ProxyView
from proxima_traffic.scheduling import BROADCAST_PROFILES, detect_broadcast_profile


def _compact_button_label(value: str, limit: int = 46) -> str:
    normalized = " ".join(value.split())
    return normalized if len(normalized) <= limit else f"{normalized[: limit - 1].rstrip()}…"


def main_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="＋ Новая рассылка в чаты",
                    callback_data="order:new",
                )
            ],
            [
                InlineKeyboardButton(
                    text="Запуски в чатах",
                    callback_data="menu:runs:0",
                ),
                InlineKeyboardButton(text="Рассылки в чатах", callback_data="menu:campaigns:0"),
            ],
            [
                InlineKeyboardButton(text="Автокомментарии", callback_data="comments:home:0"),
                InlineKeyboardButton(text="Реакции участникам", callback_data="pr:home:0"),
            ],
            [
                InlineKeyboardButton(text="Автоудаление", callback_data="dm:home"),
                InlineKeyboardButton(text="Приглашения", callback_data="inv:home"),
            ],
            [
                InlineKeyboardButton(text="📖 Теггинг в историях", callback_data="story:home"),
                InlineKeyboardButton(text="👀 Просмотр и реакции", callback_data="story_view:home"),
            ],
            [
                InlineKeyboardButton(text="Чаты и списки", callback_data="audiences:home"),
                InlineKeyboardButton(text="База подписчиков", callback_data="dm:lists:0"),
            ],
            [
                InlineKeyboardButton(text="Аккаунты", callback_data="menu:accounts:0"),
                InlineKeyboardButton(text="Прокси", callback_data="menu:proxies:0"),
            ],
            [
                InlineKeyboardButton(text="Шаблоны", callback_data="menu:templates:0"),
                InlineKeyboardButton(text="Сервис и настройки", callback_data="menu:settings"),
            ],
            [
                InlineKeyboardButton(text="Как начать", callback_data="menu:guide"),
                InlineKeyboardButton(text="↻ Обновить", callback_data="menu:home"),
            ],
        ]
    )


def guide_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="1 · Аккаунты", callback_data="menu:accounts:0"),
                InlineKeyboardButton(text="2 · Чаты", callback_data="audiences:home"),
            ],
            [
                InlineKeyboardButton(
                    text="3 · Создать и проверить рассылку",
                    callback_data="order:new",
                )
            ],
            [InlineKeyboardButton(text="4 · Посмотреть результаты", callback_data="menu:runs:0")],
            [InlineKeyboardButton(text="⌂ Главная", callback_data="menu:home")],
        ]
    )


def order_type_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="Активная рассылка · по умолчанию",
                    callback_data="order:draft:broadcast",
                )
            ],
            [
                InlineKeyboardButton(
                    text="↳ Диалог от нескольких аккаунтов",
                    callback_data="order:draft:dialogue",
                )
            ],
            [
                InlineKeyboardButton(
                    text="Открыть рассылки",
                    callback_data="menu:campaigns:0",
                )
            ],
            [InlineKeyboardButton(text="⌂ Главная", callback_data="menu:home")],
        ]
    )


def order_draft_menu(data: dict[str, object]) -> InlineKeyboardMarkup:
    mode = str(data.get("order_mode", "broadcast"))
    has_audience = bool(
        data.get("target_id") is not None
        or data.get("target_list_id") is not None
        or data.get("order_selected_target_ids")
    )
    if mode == "broadcast":
        sender_count = len(data.get("sender_account_ids", []))
        content_ready = _has_broadcast_content(data)
        senders_ready = sender_count > 0
    else:
        sender_count = len(
            {
                int(step.get("account_id") or 0)
                for step in data.get("dialogue_steps", [])
                if isinstance(step, dict)
            }
        )
        content_ready = len(data.get("dialogue_steps", [])) >= 2
        senders_ready = sender_count >= 2
    ready = has_audience and senders_ready and content_ready
    rows: list[list[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton(
                text="✎ Название",
                callback_data="order:edit:name",
            ),
            InlineKeyboardButton(
                text=("✓ Чаты" if has_audience else "! Чаты"),
                callback_data="order:edit:audience",
            ),
        ]
    ]
    independent = False
    if mode == "broadcast":
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"{'✓' if sender_count else '!'} Отправители · {sender_count}",
                    callback_data="order:edit:senders",
                ),
                InlineKeyboardButton(
                    text=(
                        f"✓ Пост · {_draft_media_label(data)}"
                        if content_ready and _draft_media_label(data)
                        else "✓ Пост"
                        if content_ready
                        else "! Пост"
                    ),
                    callback_data="order:edit:text",
                ),
            ]
        )
        reaction_count = int(data.get("reaction_count") or 0)
        reactions_enabled = bool(data.get("reactions_enabled", False)) and reaction_count > 0
        mentions_enabled = bool(data.get("hidden_mentions_enabled", False))
        engagement_label = (
            f"◇ Реакции {data.get('reaction_emoji', '👍')} × {reaction_count} · "
            f"отметки {'вкл.' if mentions_enabled else 'выкл.'}"
            if reactions_enabled
            else f"◇ Реакции выкл. · отметки {'вкл.' if mentions_enabled else 'выкл.'}"
        )
        rows.append(
            [
                InlineKeyboardButton(
                    text=engagement_label,
                    callback_data="order:engagement",
                )
            ]
        )
        independent = str(data.get("sender_mode") or "distributed") == "independent"
        rows.append(
            [
                InlineKeyboardButton(
                    text=(
                        f"↗ Независимо · {sender_count} потоков/чат"
                        if independent
                        else "≈ Умный выбор · 1 поток/чат"
                    ),
                    callback_data="order:sendermode:choose",
                )
            ]
        )
    else:
        step_count = len(data.get("dialogue_steps", []))
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"{'✓' if content_ready else '!'} Диалог · {step_count} сообщ.",
                    callback_data="order:edit:chain",
                )
            ]
        )
    smart = bool(data.get("smart_timer_mode", mode == "broadcast"))
    rows.append(
        [
            InlineKeyboardButton(
                text=(
                    "↻ Активная · до остановки"
                    if smart and bool(data.get("repeat_forever", False)) and mode == "broadcast"
                    else f"↻ Активная · до {int(data.get('smart_duration_hours', 24))} ч"
                    if smart and mode == "broadcast"
                    else f"↻ Повторять диалоги · до {int(data.get('smart_duration_hours', 24))} ч"
                    if smart
                    else "Один проход"
                ),
                callback_data="order:schedule:choose",
            )
        ]
    )
    if smart:
        visibility_depth = int(
            data.get(
                "min_messages_between_posts",
                BROADCAST_PROFILES["active"].min_messages_between_posts,
            )
        )
        duration_hours = int(
            data.get("smart_duration_hours", BROADCAST_PROFILES["active"].duration_hours)
        )
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"После {visibility_depth} новых сообщ.",
                    callback_data="order:edit:visibility",
                ),
                InlineKeyboardButton(
                    text=(
                        "∞ До остановки"
                        if bool(data.get("repeat_forever", False))
                        else f"◷ Работать · {duration_hours} ч"
                    ),
                    callback_data="order:edit:duration",
                ),
            ]
        )
        selected_profile = str(data.get("broadcast_profile", "active"))
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"{'✓ ' if selected_profile == 'active' else ''}↗ Активная",
                    callback_data="order:profile:active",
                ),
                InlineKeyboardButton(
                    text=f"{'✓ ' if selected_profile == 'balanced' else ''}≈ Средняя",
                    callback_data="order:profile:balanced",
                ),
                InlineKeyboardButton(
                    text=f"{'✓ ' if selected_profile == 'gentle' else ''}○ Бережная",
                    callback_data="order:profile:gentle",
                ),
            ]
        )
        rows.append(
            [
                InlineKeyboardButton(
                    text="Дополнительные условия",
                    callback_data="order:advanced",
                )
            ]
        )
    elif mode == "broadcast":
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"◷ Разложить за · {int(data.get('spread_hours', 0))} ч",
                    callback_data="order:edit:spread",
                )
            ]
        )
    if mode == "broadcast" and content_ready:
        rows.append(
            [
                InlineKeyboardButton(
                    text="Предпросмотр для меня",
                    callback_data="order:preview",
                )
            ]
        )
    if ready:
        rows.append(
            [
                InlineKeyboardButton(
                    text="⌕ Проверить и запустить",
                    callback_data="order:launch",
                )
            ]
        )
        rows.append(
            [
                InlineKeyboardButton(
                    text="✓ Сохранить на потом",
                    callback_data="order:save",
                )
            ]
        )
    else:
        rows.append(
            [
                InlineKeyboardButton(
                    text="! Показать, что осталось",
                    callback_data="order:check",
                )
            ]
        )
    rows.append([InlineKeyboardButton(text="× Отменить создание", callback_data="order:cancel")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _has_broadcast_content(data: dict[str, object]) -> bool:
    """A media-only post is valid too (notably voice notes and video notes)."""

    return bool(
        str(data.get("primary_text") or "").strip()
        or str(data.get("primary_media_path") or "").strip()
    )


def _draft_media_label(data: dict[str, object]) -> str:
    if not data.get("primary_media_path"):
        return ""
    return {
        "photo": "фото",
        "video": "видео",
        "document": "файл",
        "voice": "голосовое",
        "video_note": "кружок",
    }.get(str(data.get("primary_media_kind") or ""), "медиа")


def order_advanced_menu(data: dict[str, object]) -> InlineKeyboardMarkup:
    """Fine-tuning controls kept outside the short, task-focused draft card."""

    default_profile = BROADCAST_PROFILES["active"]
    visibility_depth = int(
        data.get("min_messages_between_posts", default_profile.min_messages_between_posts)
    )
    visibility_max_wait_minutes = (
        int(data.get("visibility_max_wait_seconds", default_profile.visibility_max_wait_seconds))
        // 60
    )
    check_seconds = int(
        data.get("activity_check_interval_seconds", default_profile.activity_check_interval_seconds)
    )
    check_label = f"{check_seconds // 60} мин" if check_seconds >= 60 else f"{check_seconds} сек"
    no_timer_interval_minutes = int(
        data.get("smart_no_timer_interval_minutes", default_profile.interval_minutes)
    )
    rows = [
        [
            InlineKeyboardButton(
                text=f"До повтора · {visibility_depth} сообщ.",
                callback_data="order:edit:visibility",
            ),
            InlineKeyboardButton(
                text=(
                    "◷ Только после порога"
                    if visibility_max_wait_minutes == 0
                    else f"◷ Ожидание · {visibility_max_wait_minutes} мин"
                ),
                callback_data="order:edit:maxwait",
            ),
        ],
        [
            InlineKeyboardButton(
                text=(
                    "≈ Подстраиваться · вкл."
                    if bool(data.get("activity_aware", True))
                    else "≈ Подстраиваться · выкл."
                ),
                callback_data="order:activity:toggle",
            ),
            InlineKeyboardButton(
                text=f"⌕ Проверять · {check_label}",
                callback_data="order:edit:check",
            ),
        ],
        [
            InlineKeyboardButton(
                text=f"⏱ Без таймера · {no_timer_interval_minutes} мин",
                callback_data="order:edit:interval",
            ),
            InlineKeyboardButton(
                text=f"◷ Срок · {int(data.get('smart_duration_hours', 24))} ч",
                callback_data="order:edit:duration",
            ),
        ],
    ]
    if (
        data.get("order_mode") == "broadcast"
        and str(data.get("sender_mode") or "distributed") != "independent"
    ):
        rows.append(
            [
                InlineKeyboardButton(
                    text=(
                        "? Автозамена аккаунта · вкл."
                        if bool(data.get("auto_sender_failover", True))
                        else "? Автозамена аккаунта · выкл."
                    ),
                    callback_data="order:failover:toggle",
                )
            ]
        )
    rows.append([InlineKeyboardButton(text="‹ К черновику", callback_data="order:back")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def order_schedule_mode_menu(data: dict[str, object]) -> InlineKeyboardMarkup:
    """Choose delivery behaviour explicitly instead of silently toggling it."""

    mode = str(data.get("order_mode", "broadcast"))
    smart = bool(data.get("smart_timer_mode", mode == "broadcast"))
    duration_hours = max(1, int(data.get("smart_duration_hours", 24)))
    repeat_forever = bool(data.get("repeat_forever", False))
    active_label = (
        "↻ Активная · до остановки"
        if repeat_forever and mode == "broadcast"
        else f"↻ Активная · до {duration_hours} ч"
        if mode == "broadcast"
        else f"↻ Повторять диалоги · до {duration_hours} ч"
    )
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text=f"{'✓ ' if not smart else ''}Один проход",
                    callback_data="order:schedule:set:once",
                )
            ],
            [
                InlineKeyboardButton(
                    text=f"{'✓ ' if smart else ''}{active_label}",
                    callback_data="order:schedule:set:active",
                )
            ],
            [InlineKeyboardButton(text="‹ К черновику", callback_data="order:back")],
        ]
    )


def order_launch_confirmation() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="⌕ Проверить готовность",
                    callback_data="order:launch:confirm",
                )
            ],
            [InlineKeyboardButton(text="‹ Вернуться к настройке", callback_data="order:back")],
        ]
    )


def order_interval_presets() -> InlineKeyboardMarkup:
    return _order_number_presets(
        "interval",
        [(3, "3 мин"), (5, "5 мин "), (10, "10 мин"), (20, "20 мин"), (60, "1 час")],
    )


def order_duration_presets() -> InlineKeyboardMarkup:
    return _order_number_presets(
        "duration",
        [
            (0, "∞ До остановки"),
            (6, "6 ч"),
            (12, "12 ч"),
            (24, "24 ч "),
            (48, "2 суток"),
            (72, "3 суток"),
            (168, "7 суток"),
        ],
    )


def order_spread_presets() -> InlineKeyboardMarkup:
    return _order_number_presets(
        "spread",
        [(0, "Сразу"), (1, "1 ч"), (3, "3 ч"), (6, "6 ч"), (12, "12 ч"), (24, "24 ч")],
    )


def _order_number_presets(
    kind: str,
    values: list[tuple[int, str]],
) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for value, label in values:
        builder.button(text=label, callback_data=f"order:preset:{kind}:{value}")
    builder.adjust(3)
    builder.row(InlineKeyboardButton(text="‹ К рассылке", callback_data="order:back"))
    return builder.as_markup()


def order_visibility_presets() -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for value in (5, 10, 12, 20, 50):
        builder.button(text=f"{value} сообщений", callback_data=f"order:preset:visibility:{value}")
    builder.adjust(2)
    builder.row(InlineKeyboardButton(text="‹ К рассылке", callback_data="order:back"))
    return builder.as_markup()


def order_activity_check_presets() -> InlineKeyboardMarkup:
    return _order_number_presets(
        "check",
        [(30, "30 сек"), (60, "60 сек "), (120, "2 мин"), (300, "5 мин")],
    )


def order_visibility_wait_presets() -> InlineKeyboardMarkup:
    return _order_number_presets(
        "maxwait",
        [
            (0, "Только после порога"),
            (5, "5 мин"),
            (10, "10 мин"),
            (15, "15 мин "),
            (30, "30 мин"),
            (60, "1 час"),
        ],
    )


def order_sender_picker(
    accounts: list[Account],
    selected_ids: set[int],
    *,
    page: int = 0,
    page_size: int = 7,
) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    pages = max(1, (len(accounts) + page_size - 1) // page_size)
    normalized_page = min(max(page, 0), pages - 1)
    start = normalized_page * page_size
    for account in accounts[start : start + page_size]:
        selected = account.id in selected_ids
        builder.button(
            text=f"{'✓' if selected else '○'} {account.label}",
            callback_data=f"order:sender:toggle:{account.id}",
        )
    builder.adjust(1)
    if pages > 1:
        navigation: list[InlineKeyboardButton] = []
        if normalized_page > 0:
            navigation.append(
                InlineKeyboardButton(
                    text="‹",
                    callback_data=f"order:sender:page:{normalized_page - 1}",
                )
            )
        navigation.append(
            InlineKeyboardButton(
                text=f"{normalized_page + 1} / {pages}",
                callback_data="noop",
            )
        )
        if normalized_page + 1 < pages:
            navigation.append(
                InlineKeyboardButton(
                    text="›",
                    callback_data=f"order:sender:page:{normalized_page + 1}",
                )
            )
        builder.row(*navigation)
        jumps: list[InlineKeyboardButton] = []
        if normalized_page > 1:
            jumps.append(
                InlineKeyboardButton(text="‹‹ В начало", callback_data="order:sender:page:0")
            )
        if normalized_page > 10:
            jumps.append(
                InlineKeyboardButton(
                    text="−10",
                    callback_data=f"order:sender:page:{max(0, normalized_page - 10)}",
                )
            )
        if normalized_page + 10 < pages - 1:
            jumps.append(
                InlineKeyboardButton(
                    text="+10",
                    callback_data=(f"order:sender:page:{min(pages - 1, normalized_page + 10)}"),
                )
            )
        if normalized_page < pages - 2:
            jumps.append(
                InlineKeyboardButton(
                    text="В конец ››",
                    callback_data=f"order:sender:page:{pages - 1}",
                )
            )
        if jumps:
            builder.row(*jumps)
    builder.row(
        InlineKeyboardButton(text="Выбрать все", callback_data="order:sender:all"),
        InlineKeyboardButton(text="Очистить", callback_data="order:sender:clear"),
    )
    builder.row(InlineKeyboardButton(text="✓ Готово", callback_data="order:sender:done"))
    builder.row(InlineKeyboardButton(text="‹ К рассылке", callback_data="order:back"))
    return builder.as_markup()


def order_back_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="‹ К рассылке", callback_data="order:back")]]
    )


def order_audience_source_menu(
    *,
    standalone_count: int,
    list_count: int,
) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    if list_count:
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"Списки чатов · {list_count}",
                    callback_data="order:audience:lists:0",
                )
            ]
        )
    if standalone_count:
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"✓ Выбрать чаты галочками · {standalone_count}",
                    callback_data="order:audience:chats:0",
                )
            ]
        )
    rows.append(
        [
            InlineKeyboardButton(
                text="↓ Создать новый список",
                callback_data="order:audience:create-list",
            )
        ]
    )
    rows.append([InlineKeyboardButton(text="‹ К рассылке", callback_data="order:back")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def order_target_picker(
    page: Page[Target],
    selected_ids: set[int] | None = None,
) -> InlineKeyboardMarkup:
    selected_ids = selected_ids or set()
    builder = InlineKeyboardBuilder()
    for target in page.items:
        selected = target.id in selected_ids
        builder.button(
            text=f"{'✓' if selected else '○'} {_compact_button_label(target.title, 52)}",
            callback_data=f"order:audience:toggle:{target.id}",
        )
    builder.adjust(1)
    _order_audience_pagination(builder, "chats", page.page, page.pages)
    builder.row(
        InlineKeyboardButton(
            text="⌕ Найти чат",
            callback_data="order:audience:search:chats",
        )
    )
    builder.row(
        InlineKeyboardButton(text="Выбрать все", callback_data="order:audience:all"),
        InlineKeyboardButton(text="Очистить", callback_data="order:audience:clear"),
    )
    builder.row(
        InlineKeyboardButton(
            text=f"✓ Готово · выбрано {len(selected_ids)}",
            callback_data="order:audience:done",
        )
    )
    builder.row(
        InlineKeyboardButton(text="‹ К выбору аудитории", callback_data="order:edit:audience")
    )
    return builder.as_markup()


def order_target_list_status(item: TargetListView) -> str:
    if not item.item_count:
        return "пустой список"
    if item.bad_count == item.item_count:
        return "все чаты исключены"
    return f"{item.approved_count} чатов" if item.approved_count else "нужно включить"


def order_target_list_picker(page: Page[TargetListView]) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for item in page.items:
        status = order_target_list_status(item)
        builder.button(
            text=(
                f"{'≡' if item.approved_count else '○'} "
                f"{_compact_button_label(item.name, 36)} · {status}"
            ),
            callback_data=f"order:audience:list:{item.id}",
        )
    builder.adjust(1)
    _order_audience_pagination(builder, "lists", page.page, page.pages)
    builder.row(
        InlineKeyboardButton(
            text="⌕ Найти список",
            callback_data="order:audience:search:lists",
        )
    )
    builder.row(
        InlineKeyboardButton(text="‹ К выбору аудитории", callback_data="order:edit:audience")
    )
    return builder.as_markup()


def order_target_list_activation_menu(target_list_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="› Включить доступные чаты и выбрать",
                    callback_data=f"order:audience:list:activate:{target_list_id}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ К выбору аудитории",
                    callback_data="order:edit:audience",
                )
            ],
            [InlineKeyboardButton(text="‹ К рассылке", callback_data="order:back")],
        ]
    )


def order_audience_search_menu(
    kind: str,
    results: list[tuple[str, str]] | None = None,
    *,
    selected_count: int | None = None,
) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for label, callback_data in results or []:
        compact = label if len(label) <= 60 else f"{label[:57]}…"
        builder.row(InlineKeyboardButton(text=compact, callback_data=callback_data))
    if results is not None:
        if kind == "chats" and selected_count is not None:
            builder.row(InlineKeyboardButton(
                text=f"✓ Готово · выбрано {selected_count}", callback_data="order:audience:done",
            ))
        builder.row(
            InlineKeyboardButton(
                text="⌕ Искать ещё",
                callback_data=f"order:audience:search:{kind}",
            )
        )
    builder.row(
        InlineKeyboardButton(
            text="‹ Вернуться к списку",
            callback_data=f"order:audience:{kind}:0",
        )
    )
    return builder.as_markup()


def order_engagement_menu(data: dict[str, object]) -> InlineKeyboardMarkup:
    """Optional publication actions, configured before the first saved launch."""

    reactions_enabled = bool(data.get("reactions_enabled", False))
    reaction_count = int(data.get("reaction_count") or 0)
    selected_emoji = str(data.get("reaction_emoji") or "👍")
    mentions_enabled = bool(data.get("hidden_mentions_enabled", False))
    cooldown_days = int(data.get("mention_cooldown_days") or 30)
    rows = [
        [
            InlineKeyboardButton(
                text=("● Реакции включены" if reactions_enabled else "○ Реакции выключены"),
                callback_data="order:engagement:reactions:toggle",
            )
        ],
        [
            InlineKeyboardButton(
                text=("✓ " if selected_emoji == emoji else "") + emoji,
                callback_data=f"order:engagement:emoji:{key}",
            )
            for key, emoji in (("like", "👍"), ("fire", "🔥"), ("heart", "❤️"), ("bolt", "⚡"))
        ],
        *[
            [
                InlineKeyboardButton(
                    text=("✓ " if reaction_count == count else "") + str(count),
                    callback_data=f"order:engagement:count:{count}",
                )
                for count in values
            ]
            for values in (range(1, 6), range(6, 11))
        ],
        [
            InlineKeyboardButton(
                text=(
                    "● Отметки участников включены"
                    if mentions_enabled
                    else "○ Отметки участников выключены"
                ),
                callback_data="order:engagement:mentions:toggle",
            )
        ],
        [
            InlineKeyboardButton(
                text=f"↻ Не повторять участника · {cooldown_days} дн.",
                callback_data="order:engagement:mentions:cooldown",
            )
        ],
        [InlineKeyboardButton(text="‹ К черновику", callback_data="order:back")],
    ]
    return InlineKeyboardMarkup(inline_keyboard=rows)


def order_mention_cooldown_menu(current_days: int) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for values in ((1, 3, 7), (14, 30, 60), (90, 180, 365)):
        builder.row(
            *(
                InlineKeyboardButton(
                    text=f"{'✓ ' if days == current_days else ''}{days} дн.",
                    callback_data=f"order:engagement:mentions:days:{days}",
                )
                for days in values
            )
        )
    builder.row(
        InlineKeyboardButton(
            text="✎ Другое значение",
            callback_data="order:engagement:mentions:custom",
        )
    )
    builder.row(InlineKeyboardButton(text="‹ К действиям", callback_data="order:engagement"))
    return builder.as_markup()


def order_sender_mode_menu(selected_mode: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text=("✓ " if selected_mode == "distributed" else "")
                    + "≈ Умный выбор · 1 поток на чат",
                    callback_data="order:sendermode:set:distributed",
                )
            ],
            [
                InlineKeyboardButton(
                    text=("✓ " if selected_mode == "independent" else "")
                    + "↗ Независимо · поток каждого аккаунта",
                    callback_data="order:sendermode:set:independent",
                )
            ],
            [InlineKeyboardButton(text="‹ К черновику", callback_data="order:back")],
        ]
    )


def campaign_sender_mode_menu(
    campaign_id: int,
    page: int,
    selected_mode: str,
) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text=("✓ " if selected_mode == "distributed" else "")
                    + "≈ Умный выбор · 1 поток на чат",
                    callback_data=f"campaign:sendermode:set:distributed:{campaign_id}:{page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text=("✓ " if selected_mode == "independent" else "")
                    + "↗ Независимо · поток каждого аккаунта",
                    callback_data=f"campaign:sendermode:set:independent:{campaign_id}:{page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ К рассылке",
                    callback_data=f"campaign:details:{campaign_id}:{page}",
                )
            ],
        ]
    )


def _order_audience_pagination(
    builder: InlineKeyboardBuilder,
    kind: str,
    page: int,
    pages: int,
) -> None:
    if pages <= 1:
        return
    navigation: list[InlineKeyboardButton] = []
    if page > 0:
        navigation.append(
            InlineKeyboardButton(
                text="‹",
                callback_data=f"order:audience:{kind}:{page - 1}",
            )
        )
    navigation.append(InlineKeyboardButton(text=f"{page + 1} / {pages}", callback_data="noop"))
    if page + 1 < pages:
        navigation.append(
            InlineKeyboardButton(
                text="›",
                callback_data=f"order:audience:{kind}:{page + 1}",
            )
        )
    builder.row(*navigation)
    jumps: list[InlineKeyboardButton] = []
    if page > 1:
        jumps.append(
            InlineKeyboardButton(text="‹‹ В начало", callback_data=f"order:audience:{kind}:0")
        )
    if page > 10:
        jumps.append(
            InlineKeyboardButton(
                text="−10",
                callback_data=f"order:audience:{kind}:{max(0, page - 10)}",
            )
        )
    if page + 10 < pages - 1:
        jumps.append(
            InlineKeyboardButton(
                text="+10",
                callback_data=f"order:audience:{kind}:{min(pages - 1, page + 10)}",
            )
        )
    if page < pages - 2:
        jumps.append(
            InlineKeyboardButton(
                text="В конец ››",
                callback_data=f"order:audience:{kind}:{pages - 1}",
            )
        )
    if jumps:
        builder.row(*jumps)


def audiences_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="Списки чатов",
                    callback_data="menu:targetlists:0",
                )
            ],
            [
                InlineKeyboardButton(
                    text="Отдельные чаты и каналы",
                    callback_data="menu:targets:0",
                )
            ],
            [
                InlineKeyboardButton(
                    text="× Исключённые чаты",
                    callback_data="target:bad:0",
                )
            ],
            [
                InlineKeyboardButton(
                    text="↓ Создать / импортировать список",
                    callback_data="target:import",
                ),
                InlineKeyboardButton(
                    text="＋ Добавить чат",
                    callback_data="target:add",
                ),
            ],
            [InlineKeyboardButton(text="↻ Обновить состояние", callback_data="audiences:home")],
            [InlineKeyboardButton(text="⌂ Главная", callback_data="menu:home")],
        ]
    )


def proxies_menu(page: ProxyPage) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    filter_labels = [
        ("all", "Все"),
        ("healthy", "● Рабочие"),
        ("problem", "× Ошибки"),
        ("unknown", "Новые"),
        ("free", "Без аккаунтов"),
    ]
    builder.row(
        *[
            InlineKeyboardButton(
                text=("✓ " if page.filter_name.value == value else "") + label,
                callback_data=f"proxy:list:{value}:0",
            )
            for value, label in filter_labels[:3]
        ]
    )
    builder.row(
        *[
            InlineKeyboardButton(
                text=("✓ " if page.filter_name.value == value else "") + label,
                callback_data=f"proxy:list:{value}:0",
            )
            for value, label in filter_labels[3:]
        ]
    )
    icons = {
        "unknown": "◇",
        "healthy": "●",
        "unhealthy": "×",
        "quarantined": "◷",
        "disabled": "Ⅱ",
    }
    for item in page.items:
        proxy = item.proxy
        tail = f" · {item.assignment_count} акк." if item.assignment_count else ""
        builder.button(
            text=f"{icons[proxy.status.value]} #{proxy.id} {proxy.label}{tail}",
            callback_data=f"proxy:details:{proxy.id}:{page.page}",
        )
    builder.adjust(1)
    builder.row(
        InlineKeyboardButton(text="＋ Добавить прокси", callback_data="proxy:add"),
        InlineKeyboardButton(text="⌕ Проверить все", callback_data=f"proxy:checkall:{page.page}"),
    )
    builder.row(
        InlineKeyboardButton(text="Импорт TXT", callback_data="proxy:import"),
        InlineKeyboardButton(text="↻ Обновить", callback_data=f"menu:proxies:{page.page}"),
    )
    builder.row(InlineKeyboardButton(text="＋ MTProto-ссылки", callback_data="proxy:mtproto"))
    _proxy_pagination(builder, page)
    builder.row(InlineKeyboardButton(text="⌂ Главная", callback_data="menu:home"))
    return builder.as_markup()


def proxy_details_menu(item: ProxyView, page: int) -> InlineKeyboardMarkup:
    proxy = item.proxy
    rows = [
        [
            InlineKeyboardButton(
                text="⌕ Проверить", callback_data=f"proxy:check:{proxy.id}:{page}"
            ),
            InlineKeyboardButton(
                text="Ⅱ Выключить" if proxy.enabled else "› Включить",
                callback_data=f"proxy:toggle:{proxy.id}:{page}",
            ),
        ]
    ]
    rows.append(
        [
            InlineKeyboardButton(
                text=(
                    "◇ Адрес и secret" if proxy.protocol.value == "mtproto" else "◇ Адрес и пароль"
                ),
                callback_data=f"proxy:edit:{proxy.id}:{page}",
            ),
            InlineKeyboardButton(
                text="Название",
                callback_data=f"proxy:meta:{proxy.id}:{page}",
            ),
        ]
    )
    if proxy.protocol.value != "mtproto":
        rows.append(
            [
                InlineKeyboardButton(
                    text=("↻ Сменить IP у всех" if item.assignment_count > 1 else "↻ Сменить IP"),
                    callback_data=f"proxy:rotate:{proxy.id}:{page}",
                ),
                InlineKeyboardButton(
                    text="↗ Ссылка ротации",
                    callback_data=f"proxy:rotation:{proxy.id}:{page}",
                ),
            ]
        )
    if item.assignment_key:
        rows.append(
            [
                InlineKeyboardButton(
                    text="Снять со всех аккаунтов",
                    callback_data=f"proxy:release:{proxy.id}:{page}",
                )
            ]
        )
    rows.extend(
        [
            [
                InlineKeyboardButton(
                    text="× Удалить", callback_data=f"proxy:delete:ask:{proxy.id}:{page}"
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ К прокси",
                    callback_data=f"menu:proxies:{page}",
                )
            ],
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def campaign_variants_menu(
    campaign: Campaign,
    variants: list[BroadcastContentVariant],
    page: int,
) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    for index, variant in enumerate(variants, start=1):
        content_label = (
            " · ≡ контакт"
            if variant.contact is not None
            else f" · {len(variant.media)} медиа"
            if variant.media
            else ""
        )
        rows.append(
            [
                InlineKeyboardButton(
                    text=(
                        f"{'●' if variant.enabled else '◇'} {index}. {variant.name}{content_label}"
                    ),
                    callback_data=(
                        f"campaign:variant:view:{campaign.id}:{variant.variant_id}:{page}"
                    ),
                )
            ]
        )
    if len(variants) < MAX_CONTENT_VARIANTS:
        rows.append(
            [
                InlineKeyboardButton(
                    text="＋ Текст / медиа",
                    callback_data=f"campaign:variant:add:{campaign.id}:{page}",
                ),
                InlineKeyboardButton(
                    text="Контакт",
                    callback_data=f"campaign:variant:contact:add:{campaign.id}:{page}",
                ),
            ]
        )
    rows.append(
        [
            InlineKeyboardButton(
                text="‹ К рассылке",
                callback_data=f"campaign:details:{campaign.id}:{page}",
            )
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def campaign_variant_menu(
    campaign: Campaign,
    variant: BroadcastContentVariant,
    *,
    variant_count: int,
    page: int,
) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton(
                text="Отправить предпросмотр",
                callback_data=(f"campaign:preview:{variant.variant_id}:{campaign.id}:{page}"),
            )
        ],
    ]
    if variant.contact is not None:
        rows.append(
            [
                InlineKeyboardButton(
                    text="✎ Изменить контакт",
                    callback_data=(
                        f"campaign:variant:contact:edit:{campaign.id}:{variant.variant_id}:{page}"
                    ),
                ),
                InlineKeyboardButton(
                    text="Название",
                    callback_data=(
                        f"campaign:variant:rename:{campaign.id}:{variant.variant_id}:{page}"
                    ),
                ),
            ]
        )
    else:
        rows.append(
            [
                InlineKeyboardButton(
                    text="✎ Изменить текст",
                    callback_data=(
                        f"campaign:variant:edit:{campaign.id}:{variant.variant_id}:{page}"
                    ),
                ),
                InlineKeyboardButton(
                    text="Название",
                    callback_data=(
                        f"campaign:variant:rename:{campaign.id}:{variant.variant_id}:{page}"
                    ),
                ),
            ]
        )
    rows.append(
        [
            InlineKeyboardButton(
                text=("Ⅱ Выключить вариант" if variant.enabled else "› Включить вариант"),
                callback_data=(
                    f"campaign:variant:toggle:{campaign.id}:{variant.variant_id}:{page}"
                ),
            )
        ]
    )
    if variant.contact is None and len(variant.media) < MAX_ALBUM_ITEMS:
        rows.append(
            [
                InlineKeyboardButton(
                    text="＋ Добавить медиа в альбом",
                    callback_data=(
                        f"campaign:variant:media:add:{campaign.id}:{variant.variant_id}:{page}"
                    ),
                )
            ]
        )
    for index, item in enumerate(variant.media):
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"× Убрать {index + 1}. {item.name[:32]}",
                    callback_data=(
                        "campaign:variant:media:remove:"
                        f"{campaign.id}:{variant.variant_id}:{index}:{page}"
                    ),
                )
            ]
        )
    if variant_count > 1:
        rows.append(
            [
                InlineKeyboardButton(
                    text="× Удалить вариант",
                    callback_data=(
                        f"campaign:variant:delete:ask:{campaign.id}:{variant.variant_id}:{page}"
                    ),
                )
            ]
        )
    rows.append(
        [
            InlineKeyboardButton(
                text="‹ Ко всем вариантам",
                callback_data=f"campaign:variants:{campaign.id}:{page}",
            )
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def campaign_variant_delete_confirmation(
    campaign_id: int,
    variant_id: str,
    page: int,
) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="× Да, удалить вариант",
                    callback_data=(
                        f"campaign:variant:delete:confirm:{campaign_id}:{variant_id}:{page}"
                    ),
                )
            ],
            [
                InlineKeyboardButton(
                    text="× Отмена",
                    callback_data=f"campaign:variant:view:{campaign_id}:{variant_id}:{page}",
                )
            ],
        ]
    )


def campaign_variant_input_cancel(campaign_id: int, page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="× Отмена",
                    callback_data=f"campaign:variants:{campaign_id}:{page}",
                )
            ]
        ]
    )


def proxy_delete_confirmation(proxy_id: int, page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="× Да, удалить",
                    callback_data=f"proxy:delete:confirm:{proxy_id}:{page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ Нет, оставить", callback_data=f"proxy:details:{proxy_id}:{page}"
                )
            ],
        ]
    )


def proxy_groups_menu(groups: list[ProxyGroup]) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for group in groups:
        builder.row(
            InlineKeyboardButton(
                text=f"{group.name}",
                callback_data=f"proxy:groupfilter:{group.id}:0",
            ),
            InlineKeyboardButton(text="×", callback_data=f"proxy:group:delete:ask:{group.id}"),
        )
    builder.row(InlineKeyboardButton(text="＋ Создать группу", callback_data="proxy:group:add"))
    builder.row(InlineKeyboardButton(text="‹ К прокси", callback_data="menu:proxies:0"))
    return builder.as_markup()


_ACCOUNT_FILTER_BUTTONS: tuple[tuple[AccountListFilter, str], ...] = (
    (AccountListFilter.ALL, "Все"),
    (AccountListFilter.READY, "Сессия проверена"),
    (AccountListFilter.NEEDS_ATTENTION, "Нужно внимание"),
    (AccountListFilter.PROFILE_INCOMPLETE, "Профиль не оформлен"),
    (AccountListFilter.PREMIUM, "☆ Premium"),
    (AccountListFilter.ORDINARY, "Обычные"),
    (AccountListFilter.UNKNOWN, "Premium не проверен"),
    (AccountListFilter.PAUSED, "На паузе"),
    (AccountListFilter.NO_SESSION, "Без сессии"),
)

_ACCOUNT_FILTER_CODES = {
    AccountListFilter.ALL: "a",
    AccountListFilter.PREMIUM: "p",
    AccountListFilter.ORDINARY: "o",
    AccountListFilter.UNKNOWN: "u",
    AccountListFilter.READY: "r",
    AccountListFilter.NEEDS_ATTENTION: "n",
    AccountListFilter.PROFILE_INCOMPLETE: "i",
    AccountListFilter.PAUSED: "s",
    AccountListFilter.NO_SESSION: "x",
}


def account_filter_label(account_filter: AccountListFilter | str) -> str:
    try:
        normalized = AccountListFilter(account_filter)
    except ValueError:
        return "Все"
    return dict(_ACCOUNT_FILTER_BUTTONS).get(normalized, "Все")


def account_filter_callback_code(account_filter: AccountListFilter | str) -> str:
    return _ACCOUNT_FILTER_CODES[AccountListFilter(account_filter)]


def _account_scope_group(group_id: int | None) -> str:
    return "all" if group_id is None else str(max(0, int(group_id)))


def account_browse_data(
    account_filter: AccountListFilter | str,
    group_id: int | None,
    page: int,
) -> str:
    return (
        f"account:browse:{account_filter_callback_code(account_filter)}:"
        f"{_account_scope_group(group_id)}:{max(0, int(page))}"
    )


def _account_pagination(
    builder: InlineKeyboardBuilder,
    page: Page[Account],
    *,
    account_filter: AccountListFilter | str,
    group_id: int | None,
) -> None:
    if page.pages <= 1:
        return

    def callback_for(page_number: int) -> str:
        return account_browse_data(account_filter, group_id, page_number)

    navigation: list[InlineKeyboardButton] = []
    if page.page > 0:
        navigation.append(InlineKeyboardButton(text="‹", callback_data=callback_for(page.page - 1)))
    navigation.append(
        InlineKeyboardButton(text=f"{page.page + 1} / {page.pages}", callback_data="noop")
    )
    if page.page + 1 < page.pages:
        navigation.append(InlineKeyboardButton(text="›", callback_data=callback_for(page.page + 1)))
    builder.row(*navigation)
    jumps: list[InlineKeyboardButton] = []
    if page.page > 1:
        jumps.append(InlineKeyboardButton(text="« В начало", callback_data=callback_for(0)))
    if page.page > 10:
        jumps.append(InlineKeyboardButton(text="−10", callback_data=callback_for(page.page - 10)))
    if page.page + 10 < page.pages - 1:
        jumps.append(InlineKeyboardButton(text="+10", callback_data=callback_for(page.page + 10)))
    if page.page < page.pages - 2:
        jumps.append(
            InlineKeyboardButton(text="В конец »", callback_data=callback_for(page.pages - 1))
        )
    if jumps:
        builder.row(*jumps)


def accounts_menu(
    page: Page[Account],
    *,
    account_filter: AccountListFilter | str = AccountListFilter.ALL,
    group_id: int | None = None,
) -> InlineKeyboardMarkup:
    normalized_filter = AccountListFilter(account_filter)
    scope = _account_scope_group(group_id)
    builder = InlineKeyboardBuilder()
    for account in page.items:
        icon = _account_icon(account)
        builder.button(
            text=f"{icon} {_compact_button_label(account.label, 40)}",
            callback_data=(
                f"account:view:{account.id}:{account_filter_callback_code(normalized_filter)}:"
                f"{scope}:{page.page}"
            ),
        )
    builder.adjust(1)
    builder.row(
        InlineKeyboardButton(
            text=f"{account_filter_label(normalized_filter)}",
            callback_data=(
                f"account:filters:{account_filter_callback_code(normalized_filter)}:"
                f"{scope}:{page.page}"
            ),
        ),
        InlineKeyboardButton(
            text="Группы",
            callback_data=(
                f"account:groups:{account_filter_callback_code(normalized_filter)}:"
                f"{scope}:{page.page}"
            ),
        ),
    )
    builder.row(
        InlineKeyboardButton(
            text="↓ Импорт",
            callback_data=f"account:import:menu:{page.page}",
        ),
        InlineKeyboardButton(text="＋ Без сессии", callback_data="account:add"),
    )
    builder.row(
        InlineKeyboardButton(
            text="Массовые действия",
            callback_data=f"account:tools:{page.page}",
        )
    )
    _account_pagination(
        builder,
        page,
        account_filter=normalized_filter,
        group_id=group_id,
    )
    builder.row(
        InlineKeyboardButton(
            text="↻ Обновить список",
            callback_data=account_browse_data(normalized_filter, group_id, page.page),
        )
    )
    builder.row(InlineKeyboardButton(text="⌂ Главная", callback_data="menu:home"))
    return builder.as_markup()


def account_tools_menu(page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⌕ Проверить все сессии",
                              callback_data=f"account:check:all:{page}")],
        [InlineKeyboardButton(text="Проверить все в @SpamBot",
                              callback_data=f"account:spambot:all:{page}")],
        [InlineKeyboardButton(text="⇄ Имена", callback_data="account:names:menu"),
         InlineKeyboardButton(text="Описания", callback_data="account:about:bulk")],
        [InlineKeyboardButton(text="Аватары", callback_data="account:avatars:bulk")],
        [InlineKeyboardButton(text="Очистить невалидные сессии",
                              callback_data=f"account:check:purge:ask:{page}")],
        [InlineKeyboardButton(text="‹ К аккаунтам", callback_data=f"menu:accounts:{page}")],
    ])


def account_filters_menu(
    *,
    selected_filter: AccountListFilter | str,
    group_id: int | None,
    page: int,
) -> InlineKeyboardMarkup:
    normalized = AccountListFilter(selected_filter)
    builder = InlineKeyboardBuilder()
    for account_filter, label in _ACCOUNT_FILTER_BUTTONS:
        marker = "✓ " if account_filter is normalized else ""
        builder.button(
            text=f"{marker}{label}",
            callback_data=account_browse_data(account_filter, group_id, 0),
        )
    builder.adjust(2, 1, 2, 1, 2, 1)
    builder.row(
        InlineKeyboardButton(
            text="‹ К списку",
            callback_data=account_browse_data(normalized, group_id, page),
        )
    )
    return builder.as_markup()


def account_groups_menu(
    groups: list[AccountGroupView],
    *,
    account_filter: AccountListFilter | str,
    group_id: int | None,
    page: int,
) -> InlineKeyboardMarkup:
    normalized = AccountListFilter(account_filter)
    scope = _account_scope_group(group_id)
    builder = InlineKeyboardBuilder()
    builder.row(
        InlineKeyboardButton(
            text=("Все группы" if group_id is None else "Все группы"),
            callback_data=account_browse_data(normalized, None, 0),
        ),
        InlineKeyboardButton(
            text=("Без группы" if group_id == 0 else "Без группы"),
            callback_data=account_browse_data(normalized, 0, 0),
        ),
    )
    for item in groups:
        marker = "✓ " if group_id == item.id else ""
        icon = "☆" if item.is_system else "≡"
        settings_button = (
            InlineKeyboardButton(
                text="ℹ️" if item.is_system else "≡",
                callback_data=(
                    f"account:group:view:{item.id}:{account_filter_callback_code(normalized)}:"
                    f"{scope}:{page}"
                ),
            ),
        )
        builder.row(
            InlineKeyboardButton(
                text=(
                    f"{marker}{icon} {_compact_button_label(item.name, 31)} · {item.account_count}"
                ),
                callback_data=account_browse_data(normalized, item.id, 0),
            ),
            *settings_button,
        )
    builder.row(
        InlineKeyboardButton(
            text="＋ Создать группу",
            callback_data=(
                f"account:group:add:list:{account_filter_callback_code(normalized)}:{scope}:{page}"
            ),
        )
    )
    builder.row(
        InlineKeyboardButton(
            text="‹ К аккаунтам",
            callback_data=account_browse_data(normalized, group_id, page),
        )
    )
    return builder.as_markup()


def account_group_details_menu(
    group_id: int,
    *,
    account_filter: AccountListFilter | str,
    group_scope_id: int | None,
    page: int,
    is_system: bool = False,
) -> InlineKeyboardMarkup:
    normalized = AccountListFilter(account_filter)
    scope = _account_scope_group(group_scope_id)
    rows: list[list[InlineKeyboardButton]] = []
    if not is_system:
        rows.extend(
            [
                [
                    InlineKeyboardButton(
                        text="○ Настроить состав",
                        callback_data=(
                            f"account:group:members:{group_id}:"
                            f"{account_filter_callback_code(normalized)}:0"
                        ),
                    )
                ],
                [
                    InlineKeyboardButton(
                        text="✎ Название и описание",
                        callback_data=(
                            f"account:group:edit:{group_id}:{account_filter_callback_code(normalized)}:"
                            f"{scope}:{page}"
                        ),
                    )
                ],
                [
                    InlineKeyboardButton(
                        text="× Удалить только группу",
                        callback_data=(
                            f"account:group:delete:ask:{group_id}:"
                            f"{account_filter_callback_code(normalized)}:{scope}:{page}"
                        ),
                    )
                ],
            ]
        )
    rows.append(
        [
            InlineKeyboardButton(
                text="‹ К группам",
                callback_data=(
                    f"account:groups:{account_filter_callback_code(normalized)}:{scope}:{page}"
                ),
            )
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def account_group_members_menu(
    group_id: int,
    page: Page[Account],
    selected_account_ids: set[int],
    *,
    account_filter: AccountListFilter | str,
) -> InlineKeyboardMarkup:
    normalized = AccountListFilter(account_filter)
    builder = InlineKeyboardBuilder()
    for account in page.items:
        selected = account.id in selected_account_ids
        builder.button(
            text=f"{'✓' if selected else '◻️'} {_compact_button_label(account.label, 37)}",
            callback_data=(
                f"account:group:member:toggle:{group_id}:{account.id}:"
                f"{account_filter_callback_code(normalized)}:{page.page}"
            ),
        )
    builder.adjust(1)
    builder.row(
        InlineKeyboardButton(
            text="Выбрать страницу",
            callback_data=(
                f"account:group:member:page:on:{group_id}:"
                f"{account_filter_callback_code(normalized)}:{page.page}"
            ),
        ),
        InlineKeyboardButton(
            text="◻️ Снять страницу",
            callback_data=(
                f"account:group:member:page:off:{group_id}:"
                f"{account_filter_callback_code(normalized)}:{page.page}"
            ),
        ),
    )
    if page.pages > 1:
        navigation: list[InlineKeyboardButton] = []
        if page.page > 0:
            navigation.append(
                InlineKeyboardButton(
                    text="‹",
                    callback_data=(
                        f"account:group:members:{group_id}:{account_filter_callback_code(normalized)}:"
                        f"{page.page - 1}"
                    ),
                )
            )
        navigation.append(
            InlineKeyboardButton(text=f"{page.page + 1} / {page.pages}", callback_data="noop")
        )
        if page.page + 1 < page.pages:
            navigation.append(
                InlineKeyboardButton(
                    text="›",
                    callback_data=(
                        f"account:group:members:{group_id}:{account_filter_callback_code(normalized)}:"
                        f"{page.page + 1}"
                    ),
                )
            )
        builder.row(*navigation)
    builder.row(
        InlineKeyboardButton(
            text="Фильтр аккаунтов",
            callback_data=(
                f"account:group:member:filters:{group_id}:"
                f"{account_filter_callback_code(normalized)}:{page.page}"
            ),
        )
    )
    builder.row(
        InlineKeyboardButton(
            text="‹ К группе",
            callback_data=(
                f"account:group:view:{group_id}:{account_filter_callback_code(normalized)}:all:0"
            ),
        )
    )
    return builder.as_markup()


def account_group_member_filters_menu(
    group_id: int,
    *,
    selected_filter: AccountListFilter | str,
    page: int,
) -> InlineKeyboardMarkup:
    normalized = AccountListFilter(selected_filter)
    builder = InlineKeyboardBuilder()
    for account_filter, label in _ACCOUNT_FILTER_BUTTONS:
        marker = "✓ " if account_filter is normalized else ""
        builder.button(
            text=f"{marker}{label}",
            callback_data=(
                f"account:group:members:{group_id}:{account_filter_callback_code(account_filter)}:0"
            ),
        )
    builder.adjust(2, 1, 2, 1, 2, 1)
    builder.row(
        InlineKeyboardButton(
            text="‹ К составу",
            callback_data=(
                f"account:group:members:{group_id}:{account_filter_callback_code(normalized)}:{page}"
            ),
        )
    )
    return builder.as_markup()


def account_membership_menu(
    account_id: int,
    groups: list[AccountGroupView],
    selected_group_ids: set[int],
    *,
    account_filter: AccountListFilter | str,
    group_scope_id: int | None,
    page: int,
) -> InlineKeyboardMarkup:
    normalized = AccountListFilter(account_filter)
    scope = _account_scope_group(group_scope_id)
    builder = InlineKeyboardBuilder()
    for group in groups:
        if group.is_system:
            continue
        selected = group.id in selected_group_ids
        builder.row(
            InlineKeyboardButton(
                text=("✓ " if selected else "◻️ ") + _compact_button_label(group.name, 42),
                callback_data=(
                    f"am:t:{account_id}:{group.id}:{account_filter_callback_code(normalized)}:"
                    f"{scope}:{page}"
                ),
            )
        )
    if not groups:
        builder.row(
            InlineKeyboardButton(
                text="＋ Создать первую группу",
                callback_data=(
                    f"account:group:add:member:{account_id}:"
                    f"{account_filter_callback_code(normalized)}:{scope}:{page}"
                ),
            )
        )
    else:
        builder.row(
            InlineKeyboardButton(
                text="＋ Создать группу",
                callback_data=(
                    f"account:group:add:member:{account_id}:"
                    f"{account_filter_callback_code(normalized)}:{scope}:{page}"
                ),
            )
        )
    builder.row(
        InlineKeyboardButton(
            text="‹ К карточке аккаунта",
            callback_data=(
                f"account:view:{account_id}:{account_filter_callback_code(normalized)}:"
                f"{scope}:{page}"
            ),
        )
    )
    return builder.as_markup()


def account_group_delete_confirmation(
    group_id: int,
    *,
    account_filter: AccountListFilter | str,
    group_scope_id: int | None,
    page: int,
) -> InlineKeyboardMarkup:
    normalized = AccountListFilter(account_filter)
    scope = _account_scope_group(group_scope_id)
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="× Да, удалить группу",
                    callback_data=(
                        f"account:group:delete:confirm:{group_id}:"
                        f"{account_filter_callback_code(normalized)}:"
                        f"{scope}:{page}"
                    ),
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ Оставить группу",
                    callback_data=(
                        f"account:group:view:{group_id}:{account_filter_callback_code(normalized)}:"
                        f"{scope}:{page}"
                    ),
                )
            ],
        ]
    )


def account_bulk_check_menu(
    revoked_accounts: list[tuple[int, str]],
    *,
    page: int,
) -> InlineKeyboardMarkup:
    """Offer deliberate deletion only after Telegram rejected the access."""
    builder = InlineKeyboardBuilder()
    if revoked_accounts:
        builder.row(
            InlineKeyboardButton(
                text=f"× Удалить все точно невалидные ({len(revoked_accounts)})",
                callback_data=f"account:check:purge:ask:{page}",
            )
        )
    for account_id, label in revoked_accounts[:12]:
        builder.row(
            InlineKeyboardButton(
                text=f"× Удалить · {_compact_button_label(label, 34)}",
                callback_data=f"account:delete:ask:{account_id}:{page}",
            )
        )
    builder.row(
        InlineKeyboardButton(
            text="↻ Повторить быструю проверку",
            callback_data=f"account:check:all:{page}",
        ),
        InlineKeyboardButton(
            text="Проверить @SpamBot",
            callback_data=f"account:spambot:all:{page}",
        ),
    )
    builder.row(InlineKeyboardButton(text="‹ К аккаунтам", callback_data=f"menu:accounts:{page}"))
    return builder.as_markup()


def account_bulk_spambot_menu(page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="↻ Проверить @SpamBot снова",
                    callback_data=f"account:spambot:all:{page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="⌕ Проверить сессии",
                    callback_data=f"account:check:all:{page}",
                )
            ],
            [InlineKeyboardButton(text="‹ К аккаунтам", callback_data=f"menu:accounts:{page}")],
        ]
    )


def account_bulk_cleanup_confirmation(
    page: int, *, token: str | None = None, count: int | None = None
) -> InlineKeyboardMarkup:
    rows = []
    if count != 0:
        rows.append([InlineKeyboardButton(
            text=f"× Перепроверить и удалить ({count})" if count is not None
            else "× Да, перепроверить и очистить",
            callback_data=f"account:check:purge:confirm:{page}" + (f":{token}" if token else ""),
        )])
    rows.append([InlineKeyboardButton(
        text="‹ К аккаунтам", callback_data=f"menu:accounts:{page}",
    )])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def account_bulk_cleanup_result_menu(page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="↻ Проверить сессии снова",
                    callback_data=f"account:check:all:{page}",
                )
            ],
            [InlineKeyboardButton(text="‹ К аккаунтам", callback_data=f"menu:accounts:{page}")],
        ]
    )


def account_import_sources_menu(page: int = 0) -> InlineKeyboardMarkup:
    """Present one unambiguous import choice before asking for sensitive data."""

    source_page = max(0, int(page))
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="↓ TData из Telegram Desktop (.zip)",
                    callback_data=f"account:import:tdata:{source_page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="Файл .session (Telethon / Pyrogram)",
                    callback_data=f"account:import:session:{source_page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="ZIP с несколькими аккаунтами",
                    callback_data=f"account:import:archive:{source_page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="JSON сессии",
                    callback_data=f"account:import:json:{source_page}",
                ),
                InlineKeyboardButton(
                    text="Строка сессии",
                    callback_data=f"account:import:string:{source_page}",
                ),
            ],
            [
                InlineKeyboardButton(
                    text="‹ К аккаунтам",
                    callback_data=f"menu:accounts:{source_page}",
                )
            ],
        ]
    )


def account_import_result_menu(page: int = 0) -> InlineKeyboardMarkup:
    source_page = max(0, int(page))
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="Импортировать ещё архив",
                    callback_data=f"account:import:archive:{source_page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ К аккаунтам",
                    callback_data=f"menu:accounts:{source_page}",
                )
            ],
        ]
    )


def _account_source_value(account: Account) -> str:
    source = getattr(account, "session_source", None)
    return source.value if source is not None else "none"


def account_details_menu(
    account: Account,
    page: int,
    *,
    has_proxy: bool,
    can_rotate_proxy: bool = False,
    shared_proxy_accounts: int = 0,
    back_callback: str | None = None,
    groups_callback: str | None = None,
) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    has_session = _account_source_value(account) != "none"
    protected_pause = bool(
        account.status.value != "active"
        and (
            getattr(account, "cooldown_reason", None) in ACCOUNT_PROTECTED_PAUSE_REASONS
            or (account.cooldown_until is not None
                and ensure_utc(account.cooldown_until) > utc_now())
            or not account.authorized
        )
    )
    builder.row(
        InlineKeyboardButton(
            text="Название в панели",
            callback_data=f"account:label:edit:{account.id}:{page}",
        )
    )
    builder.row(
        InlineKeyboardButton(
            text="Группы аккаунта",
            callback_data=groups_callback or f"account:membership:{account.id}:a:all:{page}",
        )
    )
    if has_session:
        builder.row(
            InlineKeyboardButton(
                text="Проверить сессию и SpamBot",
                callback_data=f"account:check:{account.id}:{page}",
            )
        )
        builder.row(
            InlineKeyboardButton(
                text="✎ Имя Telegram",
                callback_data=f"account:name:edit:{account.id}:{page}",
            ),
            InlineKeyboardButton(
                text="Имя из базы",
                callback_data=f"account:name:catalog:{account.id}:{page}",
            ),
        )
        builder.row(
            InlineKeyboardButton(
                text="Аватар Telegram",
                callback_data=f"account:avatar:menu:{account.id}:{page}",
            ),
            InlineKeyboardButton(
                text="Описание",
                callback_data=f"account:about:edit:{account.id}:{page}",
            ),
        )
        builder.row(InlineKeyboardButton(
            text="✎ Юзернейм" if account.username else "＋ Юзернейм",
            callback_data=f"account:username:edit:{account.id}:{page}",
        ))
    if has_session:
        proxy_button = InlineKeyboardButton(
            text="Убрать прокси" if has_proxy else "⇄ Назначить прокси",
            callback_data=(
                f"account:proxy:release:{account.id}:{page}"
                if has_proxy
                else f"account:proxy:auto:{account.id}:{page}"
            ),
        )
        if protected_pause:
            # The reason and safe recovery path are in the card.  Do not show
            # an action that the service correctly refuses.
            builder.row(proxy_button)
        else:
            builder.row(
                InlineKeyboardButton(
                    text="Ⅱ Пауза" if account.status.value == "active" else "› Включить",
                    callback_data=f"account:toggle:{account.id}:{page}",
                ),
                proxy_button,
            )
    if has_proxy and can_rotate_proxy:
        builder.row(
            InlineKeyboardButton(
                text=(
                    f"↻ Сменить IP у всех ({shared_proxy_accounts})"
                    if shared_proxy_accounts > 1
                    else "↻ Сменить IP"
                ),
                callback_data=f"account:proxy:rotate:{account.id}:{page}",
            )
        )
    builder.row(
        InlineKeyboardButton(
            text="Диагностика", callback_data=f"account:diagnostics:{account.id}:{page}",
        ),
        InlineKeyboardButton(
            text="Управление доступом", callback_data=f"account:manage:{account.id}:{page}",
        ),
    )
    builder.row(
        InlineKeyboardButton(
            text="‹ К аккаунтам",
            callback_data=back_callback or f"menu:accounts:{page}",
        )
    )
    return builder.as_markup()


def account_access_menu(account: Account, page: int) -> InlineKeyboardMarkup:
    rows = []
    if _account_source_value(account) != "none":
        rows.append([InlineKeyboardButton(
            text="Стереть сессию и доступ",
            callback_data=f"account:session:ask:{account.id}:{page}",
        )])
    else:
        rows.append([InlineKeyboardButton(
            text="↓ Импортировать сессию", callback_data=f"account:import:menu:{page}",
        )])
    rows.extend([
        [InlineKeyboardButton(text="× Удалить запись",
                              callback_data=f"account:delete:ask:{account.id}:{page}")],
        [InlineKeyboardButton(text="‹ К аккаунту",
                              callback_data=f"account:details:{account.id}:{page}")],
    ])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def account_delete_confirmation(account_id: int, page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="× Да, удалить и стереть сессию",
                    callback_data=f"account:delete:confirm:{account_id}:{page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ Нет, оставить",
                    callback_data=f"account:details:{account_id}:{page}",
                )
            ],
        ]
    )


def account_delete_blocked_menu(account_id: int, page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="К запускам", callback_data="menu:runs:0")],
            [
                InlineKeyboardButton(
                    text="‹ К аккаунту",
                    callback_data=f"account:details:{account_id}:{page}",
                )
            ],
        ]
    )


def account_session_clear_confirmation(account_id: int, page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="Да, стереть доступ",
                    callback_data=f"account:session:confirm:{account_id}:{page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ Нет, оставить",
                    callback_data=f"account:details:{account_id}:{page}",
                )
            ],
        ]
    )


def account_name_confirmation(account_id: int, page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✓ Изменить имя Telegram",
                    callback_data=f"account:name:confirm:{account_id}:{page}",
                )
            ],
            [InlineKeyboardButton(text="× Отмена", callback_data="fsm:cancel")],
        ]
    )


def account_about_confirmation(account_id: int, page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✓ Сохранить описание",
                    callback_data=f"account:about:confirm:{account_id}:{page}",
                )
            ],
            [InlineKeyboardButton(text="× Отмена", callback_data="fsm:cancel")],
        ]
    )


def account_username_confirmation(
    account_id: int, page: int, *, clear: bool,
) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(
            text="× Удалить юзернейм" if clear else "✓ Сохранить юзернейм",
            callback_data=f"account:username:confirm:{account_id}:{page}",
        )],
        [InlineKeyboardButton(text="× Отмена", callback_data="fsm:cancel")],
    ])


def account_about_bulk_menu(
    *,
    scope_label: str | None = None,
    back_callback: str = "menu:accounts:0",
) -> InlineKeyboardMarkup:
    target = f" · {_compact_button_label(scope_label, 22)}" if scope_label else ""
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text=f"✎ Установить{target}", callback_data="account:about:bulk:set"
                )
            ],
            [
                InlineKeyboardButton(
                    text=f"× Очистить{target}", callback_data="account:about:bulk:clear:ask"
                )
            ],
            [InlineKeyboardButton(text="‹ Выбрать область", callback_data=back_callback)],
        ]
    )


def account_about_bulk_result_menu() -> InlineKeyboardMarkup:
    """Safe terminal actions after a scoped bulk description operation.

    The frozen scope belongs to the completed FSM draft.  Exposing ``set`` or
    ``clear`` after that draft is cleared could make a stale callback act on a
    fallback set of accounts.
    """
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="Изменить описания ещё раз",
                    callback_data="account:about:bulk",
                )
            ],
            [InlineKeyboardButton(text="‹ К аккаунтам", callback_data="menu:accounts:0")],
        ]
    )


def account_about_bulk_confirmation(
    *,
    clear: bool = False,
    scope_label: str | None = None,
) -> InlineKeyboardMarkup:
    target = f" · {_compact_button_label(scope_label, 22)}" if scope_label else " у всех"
    label = ("× Да, очистить" if clear else "✓ Установить") + target
    action = "clear" if clear else "apply"
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text=label, callback_data=f"account:about:bulk:{action}:confirm"
                )
            ],
            [InlineKeyboardButton(text="× Отмена", callback_data="account:about:bulk")],
        ]
    )


def _profile_scope_callback(operation: str, scope: str) -> str:
    """Build a compact, handler-safe callback for a profile batch scope."""

    normalized_operation = operation.strip()
    if (
        not 1 <= len(normalized_operation) <= 24
        or not normalized_operation.replace("_", "").isalnum()
        or not normalized_operation.isascii()
    ):
        raise ValueError("operation must be a short ASCII callback token")
    return f"account:profile:scope:{normalized_operation}:{scope}"


def account_profile_scope_menu(
    groups: list[AccountGroupView],
    *,
    operation: str,
    ready_count: int,
    back_callback: str = "menu:accounts:0",
) -> InlineKeyboardMarkup:
    """Choose a deliberately limited account set before a bulk profile edit.

    The handler receives either ``...:all`` or ``...:group:<id>`` and must
    still resolve the current ready members itself.  Empty groups are omitted:
    presenting a button which cannot produce an edit preview is misleading.
    """

    builder = InlineKeyboardBuilder()
    normalized_ready_count = max(0, int(ready_count))
    builder.row(
        InlineKeyboardButton(
            text=f"○ Все готовые · {normalized_ready_count}",
            callback_data=_profile_scope_callback(operation, "all"),
        )
    )
    for group in groups:
        if group.ready_count <= 0:
            continue
        icon = "☆" if group.is_system else "≡"
        builder.row(
            InlineKeyboardButton(
                text=(
                    f"{icon} {_compact_button_label(group.name, 30)} · готово {group.ready_count}"
                ),
                callback_data=_profile_scope_callback(operation, f"group:{group.id}"),
            )
        )
    builder.row(InlineKeyboardButton(text="‹ К аккаунтам", callback_data=back_callback))
    return builder.as_markup()


def account_name_catalog_menu(
    *,
    account_id: int = 0,
    page: int = 0,
    scope_label: str | None = None,
    back_callback: str | None = None,
) -> InlineKeyboardMarkup:
    suffix = f":{account_id}:{page}"
    back = back_callback or (
        f"account:details:{account_id}:{page}" if account_id else f"menu:accounts:{page}"
    )
    back_label = f"‹ {_compact_button_label(scope_label, 34)}" if scope_label else "‹ Назад"
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="⇄ Смешанные · рекомендуется",
                    callback_data=f"account:names:preview:mixed{suffix}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="🇷🇺 Русские",
                    callback_data=f"account:names:preview:ru{suffix}",
                ),
                InlineKeyboardButton(
                    text="◎ Латиницей",
                    callback_data=f"account:names:preview:en{suffix}",
                ),
            ],
            [InlineKeyboardButton(text=back_label, callback_data=back)],
        ]
    )


def account_generated_names_confirmation(
    *,
    locale: str,
    account_id: int,
    page: int,
    scope_label: str | None = None,
    back_callback: str | None = None,
    retry_callback: str | None = None,
) -> InlineKeyboardMarkup:
    retry = retry_callback or f"account:names:preview:{locale}:{account_id}:{page}"
    back = back_callback or "fsm:cancel"
    back_label = f"‹ {_compact_button_label(scope_label, 34)}" if scope_label else "× Отмена"
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✓ Применить в Telegram",
                    callback_data="account:names:apply",
                )
            ],
            [
                InlineKeyboardButton(
                    text="⇄ Другие варианты",
                    callback_data=retry,
                )
            ],
            [InlineKeyboardButton(text=back_label, callback_data=back)],
        ]
    )


def account_avatar_menu(
    account_id: int,
    page: int,
    *,
    has_avatar: bool,
) -> InlineKeyboardMarkup:
    rows = [
        [
            InlineKeyboardButton(
                text="↑ Загрузить новый аватар",
                callback_data=f"account:avatar:upload:{account_id}:{page}",
            )
        ]
    ]
    rows.append(
        [
            InlineKeyboardButton(
                text=("× Удалить все аватары" if has_avatar else "× Очистить аватары в Telegram"),
                callback_data=f"account:avatar:delete:ask:{account_id}:{page}",
            )
        ]
    )
    rows.append(
        [
            InlineKeyboardButton(
                text="‹ К аккаунту",
                callback_data=f"account:details:{account_id}:{page}",
            )
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def account_avatar_delete_confirmation(account_id: int, page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="× Да, удалить все аватары",
                    callback_data=f"account:avatar:delete:confirm:{account_id}:{page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ Нет, оставить",
                    callback_data=f"account:avatar:menu:{account_id}:{page}",
                )
            ],
        ]
    )


def account_bulk_avatar_upload_menu() -> InlineKeyboardMarkup:
    """Leave a pending bulk-avatar upload without losing the accounts screen."""

    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="× Отмена",
                    callback_data="account:avatars:bulk:cancel",
                )
            ]
        ]
    )


def account_bulk_avatar_confirmation(*, count: int) -> InlineKeyboardMarkup:
    """Explicit irreversible confirmation for the frozen avatar target set."""

    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text=f"✓ Установить на {max(0, int(count))} аккаунтов",
                    callback_data="account:avatars:bulk:apply",
                )
            ],
            [
                InlineKeyboardButton(
                    text="× Отмена",
                    callback_data="account:avatars:bulk:cancel",
                )
            ],
        ]
    )


def account_bulk_avatar_result_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="Ещё аватары",
                    callback_data="account:avatars:bulk",
                )
            ],
            [InlineKeyboardButton(text="‹ К аккаунтам", callback_data="menu:accounts:0")],
        ]
    )


def _account_icon(account: Account) -> str:
    # SQLAlchemy column defaults are applied on flush, so a freshly assembled
    # account card can legitimately have ``status=None``. Treat that same
    # transient object as the normal active default instead of crashing the UI.
    status = getattr(account.status, "value", "active")
    if status == "disabled":
        return "×"
    if status != "active":
        return "Ⅱ"
    if _account_source_value(account) == "none":
        return "▤"
    if not getattr(account, "authorized", False):
        return "◷"
    if (
        not (getattr(account, "first_name", None) or "").strip()
        or not getattr(account, "has_profile_photo", False)
        or not (getattr(account, "about", None) or "").strip()
    ):
        return "≡"
    return "●"


def proxy_group_delete_confirmation(group_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="× Удалить только группу",
                    callback_data=f"proxy:group:delete:confirm:{group_id}",
                )
            ],
            [InlineKeyboardButton(text="× Отмена", callback_data="proxy:groups")],
        ]
    )


def targets_menu(page: Page[Target], *, filter_name: str = "all") -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for target in page.items:
        icon = target_status_icon(target)
        builder.button(
            text=f"{icon} {_compact_button_label(target.title, 54)}",
            callback_data=f"target:details:{target.id}:{page.page}",
        )
    builder.adjust(1)
    for values in (("all", "groups", "channels"), ("enabled", "disabled", "problem"), ("unknown",)):
        builder.row(*[
            InlineKeyboardButton(
                text=("✓ " if value == filter_name else "") + TARGET_FILTER_LABELS[value],
                callback_data=f"target:list:{value}:0",
            ) for value in values
        ])
    builder.row(
        InlineKeyboardButton(text="＋ Добавить чат", callback_data="target:add"),
        InlineKeyboardButton(text="⌕ Найти", callback_data="search:start:targets"),
    )
    if page.total:
        builder.row(
            InlineKeyboardButton(
                text=("› Включить все доступные" if filter_name == "all"
                      else "› Включить по фильтру"),
                callback_data=f"targets:bulk:approve:{page.page}:{filter_name}",
            ),
            InlineKeyboardButton(
                text="Ⅱ Выключить все" if filter_name == "all" else "Ⅱ Выключить по фильтру",
                callback_data=f"targets:bulk:revoke:{page.page}:{filter_name}",
            ),
        )
    if page.pages > 1:
        builder.row(*[
            InlineKeyboardButton(text=label, callback_data=f"target:list:{filter_name}:{number}")
            for label, number in (("‹", max(0, page.page - 1)),
                                  (f"{page.page + 1}/{page.pages}", page.page),
                                  ("›", min(page.pages - 1, page.page + 1)))
        ])
    builder.row(
        InlineKeyboardButton(
            text="↻ Обновить список", callback_data=f"target:list:{filter_name}:{page.page}",
        )
    )
    builder.row(InlineKeyboardButton(text="‹ К чатам и спискам", callback_data="audiences:home"))
    return builder.as_markup()


def target_details_menu(target: Target, page: int) -> InlineKeyboardMarkup:
    action = "revoke" if target.approved_by_operator else "approve"
    state_row = (
        [
            InlineKeyboardButton(
                text="↻ Вернуть чат в работу",
                callback_data=f"target:quality:restore:{target.id}:{page}:targets",
            )
        ]
        if target.quality_status == "bad"
        else [
            InlineKeyboardButton(
                text=(
                    "Ⅱ Не использовать чат" if target.approved_by_operator else "› Использовать чат"
                ),
                callback_data=f"target:{action}:{target.id}:{page}",
            )
        ]
    )
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="◷ Интервал сообщений",
                    callback_data=f"target:cooldown:{target.id}:{page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="↻ Сбросить память банов",
                    callback_data=f"target:unblock:{target.id}:{page}",
                )
            ],
            state_row,
            [
                InlineKeyboardButton(
                    text="× Удалить чат",
                    callback_data=f"target:delete:ask:{target.id}:{page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ К отдельным чатам", callback_data=f"menu:targets:{page}"
                )
            ],
        ]
    )


def bad_targets_menu(page: Page[Target]) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for target in page.items:
        builder.button(
            text=f"× {target.title} · {target.quality_score}/100",
            callback_data=f"target:bad:details:{target.id}:{page.page}",
        )
    builder.adjust(1)
    _pagination(builder, "badtargets", page.page, page.pages)
    builder.row(InlineKeyboardButton(text="‹ К чатам и спискам", callback_data="audiences:home"))
    return builder.as_markup()


def bad_target_details_menu(target: Target, page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="↻ Вернуть чат в работу",
                    callback_data=f"target:quality:restore:{target.id}:{page}:bad",
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ К исключённым чатам",
                    callback_data=f"target:bad:{page}",
                )
            ],
        ]
    )


def target_cooldown_picker() -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for minutes, label in [
        (0, "Только Telegram"),
        (30, "30 мин"),
        (60, "1 ч"),
        (120, "2 ч"),
        (360, "6 ч"),
        (1440, "24 ч"),
    ]:
        builder.button(
            text=label,
            callback_data=f"tcooldown:set:{minutes}",
        )
    builder.adjust(1, 2, 3)
    builder.row(InlineKeyboardButton(text="× Отменить изменения", callback_data="tcooldown:cancel"))
    return builder.as_markup()


def target_delete_confirmation(target_id: int, page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="× Да, удалить чат",
                    callback_data=f"target:delete:confirm:{target_id}:{page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ Нет, оставить", callback_data=f"target:details:{target_id}:{page}"
                )
            ],
        ]
    )


def campaigns_menu(page: Page[Campaign]) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for campaign in page.items:
        icon = "≡" if getattr(campaign.mode, "value", "dialogue") == "broadcast" else "↳"
        status = "" if campaign.enabled else " · Ⅱ"
        builder.button(
            text=f"{icon} {campaign.name}{status}",
            callback_data=f"campaign:details:{campaign.id}:{page.page}",
        )
    builder.adjust(1)
    builder.row(
        InlineKeyboardButton(text="↗ Новая рассылка", callback_data="order:draft:broadcast"),
        InlineKeyboardButton(text="↳ Новый диалог", callback_data="order:draft:dialogue"),
    )
    builder.row(
        InlineKeyboardButton(text="⌕ Найти рассылку", callback_data="search:start:campaigns")
    )
    builder.row(
        InlineKeyboardButton(text="Запуски и результаты", callback_data="menu:runs:0"),
        InlineKeyboardButton(text="↻ Обновить", callback_data=f"menu:campaigns:{page.page}"),
    )
    builder.row(
        InlineKeyboardButton(
            text="Ⅱ Остановить текущие отправки", callback_data="campaign:stopall:ask"
        )
    )
    _pagination(builder, "campaigns", page.page, page.pages)
    builder.row(InlineKeyboardButton(text="⌂ Главная", callback_data="menu:home"))
    return builder.as_markup()


def campaign_details_menu(campaign: Campaign, page: int) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    if campaign.enabled:
        rows.append(
            [
                InlineKeyboardButton(
                    text="↗ Проверить и перейти к запуску",
                    callback_data=f"campaign:run:ask:{campaign.id}:{page}",
                )
            ]
        )
    rows.append(
        [
            InlineKeyboardButton(
                text="⌕ Проверить доступ без запуска",
                callback_data=f"campaign:preflight:{campaign.id}:{page}",
            )
        ]
    )
    is_broadcast = getattr(campaign.mode, "value", campaign.mode) == "broadcast"
    selected_profile = (
        detect_broadcast_profile(
            duration_seconds=campaign.smart_duration_seconds,
            interval_seconds=campaign.smart_no_timer_interval_seconds,
            min_messages_between_posts=campaign.min_messages_between_posts,
            activity_check_interval_seconds=campaign.activity_check_interval_seconds,
            visibility_max_wait_seconds=campaign.visibility_max_wait_seconds,
        )
        if campaign.smart_timer_mode and campaign.activity_aware
        else None
    )
    selected_profile_key = selected_profile.key if selected_profile is not None else None
    if is_broadcast:
        independent = getattr(campaign.sender_mode, "value", campaign.sender_mode) == "independent"
        rows.append(
            [
                InlineKeyboardButton(
                    text=(
                        "↗ Независимые потоки аккаунтов"
                        if independent
                        else "≈ Умный выбор · 1 поток на чат"
                    ),
                    callback_data=f"campaign:sendermode:choose:{campaign.id}:{page}",
                )
            ]
        )
        rows.append(
            [
                InlineKeyboardButton(
                    text="○ Изменить отправителей",
                    callback_data=f"campaign:edit:senders:{campaign.id}:{page}",
                )
            ]
        )
        rows.append(
            [
                InlineKeyboardButton(
                    text="Варианты постов и медиа",
                    callback_data=f"campaign:variants:{campaign.id}:{page}",
                ),
                InlineKeyboardButton(
                    text="Посмотреть пост",
                    callback_data=f"campaign:preview:primary:{campaign.id}:{page}",
                ),
            ]
        )
        rows.append(
            [
                InlineKeyboardButton(
                    text=(
                        "◇ Отметки участников · вкл."
                        if campaign.hidden_mentions_enabled
                        else "◇ Отметки участников · выкл."
                    ),
                    callback_data=f"campaign:mentions:toggle:{campaign.id}:{page}",
                ),
                InlineKeyboardButton(
                    text=f"↻ {campaign.mention_cooldown_days} дн.",
                    callback_data=f"campaign:mentions:cooldown:{campaign.id}:{page}",
                ),
            ]
        )
    rows.append(
        [
            InlineKeyboardButton(
                text=("✎ Основное сообщение" if is_broadcast else "≡ Изменить цепочку"),
                callback_data=f"campaign:edit:content:{campaign.id}:{page}",
            )
        ]
    )
    rows.append(
        [
            InlineKeyboardButton(
                text="◎ Изменить чаты",
                callback_data=f"campaign:edit:target:{campaign.id}:{page}",
            )
        ]
    )
    if campaign.smart_timer_mode:
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"{'✓ ' if selected_profile_key == 'active' else ''}↗ Активная",
                    callback_data=f"campaign:profile:active:{campaign.id}:{page}",
                ),
                InlineKeyboardButton(
                    text=f"{'✓ ' if selected_profile_key == 'balanced' else ''}≈ Средняя",
                    callback_data=f"campaign:profile:balanced:{campaign.id}:{page}",
                ),
                InlineKeyboardButton(
                    text=f"{'✓ ' if selected_profile_key == 'gentle' else ''}○ Бережная",
                    callback_data=f"campaign:profile:gentle:{campaign.id}:{page}",
                ),
            ]
        )
    rows.append(
        [
            InlineKeyboardButton(
                text=(
                    "Реакции на публикации · вкл."
                    if campaign.reactions_enabled
                    else "Реакции на публикации · выкл."
                ),
                callback_data=f"campaign:reactions:{campaign.id}:{page}",
            )
        ]
    )
    rows.append(
        [
            InlineKeyboardButton(
                text="↻ Изменить режим отправки",
                callback_data=f"campaign:edit:schedule:{campaign.id}:{page}",
            )
        ]
    )
    if campaign.smart_timer_mode:
        rows.append(
            [
                InlineKeyboardButton(
                    text="Точные настройки",
                    callback_data=f"campaign:advanced:{campaign.id}:{page}",
                )
            ]
        )
    rows.append(
        [
            InlineKeyboardButton(
                text=(
                    "Ⅱ Приостановить новые запуски"
                    if campaign.enabled
                    else "› Разрешить новые запуски"
                ),
                callback_data=(
                    f"campaign:pause:ask:{campaign.id}:{page}"
                    if campaign.enabled
                    else f"campaign:toggle:{campaign.id}:{page}"
                ),
            ),
            InlineKeyboardButton(
                text="× Удалить",
                callback_data=f"campaign:delete:ask:{campaign.id}:{page}",
            ),
        ]
    )
    rows.append(
        [InlineKeyboardButton(text="‹ К рассылкам", callback_data=f"menu:campaigns:{page}")]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def campaign_pause_confirmation(campaign_id: int, page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="Ⅱ Да, приостановить сценарий",
                    callback_data=f"campaign:pause:confirm:{campaign_id}:{page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ Не приостанавливать",
                    callback_data=f"campaign:details:{campaign_id}:{page}",
                )
            ],
        ]
    )


def campaign_mention_cooldown_menu(
    campaign_id: int,
    *,
    page: int,
    current_days: int,
) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for values in ((1, 3, 7), (14, 30, 60), (90, 180, 365)):
        builder.row(
            *(
                InlineKeyboardButton(
                    text=f"{'✓ ' if days == current_days else ''}{days} дн.",
                    callback_data=f"campaign:mentions:days:{campaign_id}:{page}:{days}",
                )
                for days in values
            )
        )
    builder.row(
        InlineKeyboardButton(
            text="✎ Другое значение",
            callback_data=f"campaign:mentions:custom:{campaign_id}:{page}",
        )
    )
    builder.row(
        InlineKeyboardButton(
            text="‹ К рассылке",
            callback_data=f"campaign:details:{campaign_id}:{page}",
        )
    )
    return builder.as_markup()


def campaign_advanced_menu(campaign: Campaign, page: int) -> InlineKeyboardMarkup:
    default_profile = BROADCAST_PROFILES["active"]
    check_seconds = (
        campaign.activity_check_interval_seconds or default_profile.activity_check_interval_seconds
    )
    interval_seconds = (
        campaign.smart_no_timer_interval_seconds or default_profile.interval_minutes * 60
    )
    duration_seconds = campaign.smart_duration_seconds or default_profile.duration_hours * 3600
    depth = campaign.min_messages_between_posts or default_profile.min_messages_between_posts
    max_wait_seconds = campaign.visibility_max_wait_seconds
    if max_wait_seconds is None:
        max_wait_seconds = default_profile.visibility_max_wait_seconds
    check_label = f"{check_seconds // 60} мин" if check_seconds >= 60 else f"{check_seconds} сек"
    rows = [
        [
            InlineKeyboardButton(
                text=f"⏱ Интервал · {interval_seconds // 60} мин",
                callback_data=f"campaign:advanced:edit:interval:{campaign.id}:{page}",
            ),
            InlineKeyboardButton(
                text=(
                    "∞ До остановки"
                    if campaign.repeat_forever
                    else f"◷ Срок · {duration_seconds // 3600} ч"
                ),
                callback_data=f"campaign:advanced:edit:duration:{campaign.id}:{page}",
            ),
        ],
        [
            InlineKeyboardButton(
                text=f"Глубина · {depth}",
                callback_data=f"campaign:advanced:edit:depth:{campaign.id}:{page}",
            ),
            InlineKeyboardButton(
                text=(
                    "◷ Только после порога"
                    if max_wait_seconds <= 0
                    else f"◷ Лимит · {max_wait_seconds // 60} мин"
                ),
                callback_data=f"campaign:advanced:edit:maxwait:{campaign.id}:{page}",
            ),
        ],
        [
            InlineKeyboardButton(
                text=f"⌕ Проверка · {check_label}",
                callback_data=f"campaign:advanced:edit:check:{campaign.id}:{page}",
            )
        ],
        [
            InlineKeyboardButton(
                text=(
                    "≈ Адаптивность · вкл." if campaign.activity_aware else "≈ Адаптивность · выкл."
                ),
                callback_data=f"campaign:advanced:toggle:activity:{campaign.id}:{page}",
            ),
        ],
        [
            InlineKeyboardButton(
                text="‹ К рассылке",
                callback_data=f"campaign:details:{campaign.id}:{page}",
            )
        ],
    ]
    if getattr(campaign.mode, "value", campaign.mode) == "broadcast":
        rows[3].append(
            InlineKeyboardButton(
                text=(
                    "↗ Потоки независимы"
                    if getattr(campaign.sender_mode, "value", campaign.sender_mode) == "independent"
                    else "? Автозамена · вкл."
                    if campaign.auto_sender_failover
                    else "? Автозамена · выкл."
                ),
                callback_data=(
                    "noop"
                    if getattr(campaign.sender_mode, "value", campaign.sender_mode) == "independent"
                    else f"campaign:advanced:toggle:failover:{campaign.id}:{page}"
                ),
            )
        )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def campaign_reactions_menu(campaign: Campaign, page: int, step_count: int) -> InlineKeyboardMarkup:
    enabled_label = "● Реакции включены" if campaign.reactions_enabled else "○ Реакции выключены"
    rows = [
        [
            InlineKeyboardButton(
                text=enabled_label,
                callback_data=f"campaign:reactions:toggle:state:{campaign.id}:{page}",
            )
        ]
    ]
    rows.append(
        [
            InlineKeyboardButton(
                text=("✓ " if campaign.reaction_emoji == emoji else "") + emoji,
                callback_data=f"campaign:reactions:emoji:{key}:{campaign.id}:{page}",
            )
            for key, emoji in (("like", "👍"), ("fire", "🔥"), ("heart", "❤️"), ("bolt", "⚡"))
        ]
    )
    for counts in ((1, 2, 3, 4, 5), (6, 7, 8, 9, 10)):
        rows.append(
            [
                InlineKeyboardButton(
                    text=("✓ " if campaign.reaction_count == count else "") + str(count),
                    callback_data=f"campaign:reactions:count:{count}:{campaign.id}:{page}",
                )
                for count in counts
            ]
        )
    if campaign.mode == CampaignMode.DIALOGUE and step_count > 1:
        for first_step in range(1, step_count + 1, 4):
            rows.append(
                [
                    InlineKeyboardButton(
                        text=("✓ " if campaign.reaction_dialogue_step == step else "")
                        + f"Шаг {step}",
                        callback_data=(f"campaign:reactions:step:{step}:{campaign.id}:{page}"),
                    )
                    for step in range(first_step, min(first_step + 4, step_count + 1))
                ]
            )
    rows.append(
        [
            InlineKeyboardButton(
                text="‹ К рассылке", callback_data=f"campaign:details:{campaign.id}:{page}"
            )
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def campaign_edit_target_source_menu(
    *,
    standalone_count: int,
    list_count: int,
    campaign_id: int,
    campaign_page: int,
) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    if list_count:
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"Списки чатов · {list_count}",
                    callback_data=(f"campaign:edit:browse:lists:{campaign_id}:{campaign_page}:0"),
                )
            ]
        )
    if standalone_count:
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"✓ Изменить подборку чатов · {standalone_count}",
                    callback_data=(f"campaign:edit:checked:{campaign_id}:{campaign_page}:0"),
                )
            ]
        )
    rows.append(
        [
            InlineKeyboardButton(
                text="‹ Не менять",
                callback_data=f"campaign:details:{campaign_id}:{campaign_page}",
            )
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def campaign_checked_target_picker(
    page: Page[Target],
    *,
    selected_ids: set[int],
    campaign_id: int,
    campaign_page: int,
) -> InlineKeyboardMarkup:
    """Checkbox audience editor for an already saved campaign."""

    builder = InlineKeyboardBuilder()
    for target in page.items:
        selected = target.id in selected_ids
        builder.button(
            text=f"{'✓' if selected else '○'} {_compact_button_label(target.title, 52)}",
            callback_data=f"campaign:edit:checktoggle:{target.id}",
        )
    builder.adjust(1)
    prefix = f"campaign:edit:checked:{campaign_id}:{campaign_page}:"
    pagination: list[InlineKeyboardButton] = []
    if page.page > 0:
        pagination.append(InlineKeyboardButton(text="‹", callback_data=f"{prefix}{page.page - 1}"))
    pagination.append(
        InlineKeyboardButton(text=f"{page.page + 1}/{page.pages}", callback_data="noop")
    )
    if page.page + 1 < page.pages:
        pagination.append(InlineKeyboardButton(text="›", callback_data=f"{prefix}{page.page + 1}"))
    if pagination:
        builder.row(*pagination)
    builder.row(
        InlineKeyboardButton(text="⌕ Найти чат", callback_data="campaign:edit:checksearch")
    )
    builder.row(
        InlineKeyboardButton(text="Выбрать все", callback_data="campaign:edit:checkall"),
        InlineKeyboardButton(text="Очистить", callback_data="campaign:edit:checkclear"),
    )
    builder.row(
        InlineKeyboardButton(
            text=f"✓ Сохранить подборку · {len(selected_ids)}",
            callback_data="campaign:edit:checkdone",
        )
    )
    builder.row(
        InlineKeyboardButton(
            text="‹ К выбору аудитории",
            callback_data=f"campaign:edit:target:{campaign_id}:{campaign_page}",
        )
    )
    return builder.as_markup()


def campaign_edit_target_picker(
    page: Page[Target] | Page[TargetListView],
    *,
    kind: str,
    campaign_id: int,
    campaign_page: int,
) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    if kind == "lists":
        for item in page.items:
            builder.button(
                text=f"{item.name} ({item.approved_count})",  # type: ignore[union-attr]
                callback_data=f"cedit:list:{item.id}",
            )
    else:
        for item in page.items:
            builder.button(
                text=f"· {item.title}",  # type: ignore[union-attr]
                callback_data=f"cedit:target:{item.id}",
            )
    builder.adjust(1)
    builder.row(
        InlineKeyboardButton(
            text="⌕ Найти список" if kind == "lists" else "⌕ Найти чат",
            callback_data=(f"campaign:edit:search:{kind}:{campaign_id}:{campaign_page}"),
        )
    )
    if page.pages > 1:
        prefix = f"campaign:edit:browse:{kind}:{campaign_id}:{campaign_page}:"
        pagination: list[InlineKeyboardButton] = []
        if page.page > 1:
            pagination.append(InlineKeyboardButton(text="‹‹", callback_data=f"{prefix}0"))
        if page.page > 10:
            pagination.append(
                InlineKeyboardButton(text="−10", callback_data=f"{prefix}{page.page - 10}")
            )
        if page.page > 0:
            pagination.append(
                InlineKeyboardButton(text="‹", callback_data=f"{prefix}{page.page - 1}")
            )
        pagination.append(
            InlineKeyboardButton(text=f"{page.page + 1}/{page.pages}", callback_data="noop")
        )
        if page.page + 1 < page.pages:
            pagination.append(
                InlineKeyboardButton(text="›", callback_data=f"{prefix}{page.page + 1}")
            )
        if page.page + 10 < page.pages - 1:
            pagination.append(
                InlineKeyboardButton(text="+10", callback_data=f"{prefix}{page.page + 10}")
            )
        if page.page < page.pages - 2:
            pagination.append(
                InlineKeyboardButton(text="››", callback_data=f"{prefix}{page.pages - 1}")
            )
        builder.row(*pagination)
    builder.row(
        InlineKeyboardButton(
            text="‹ К выбору аудитории",
            callback_data=f"campaign:edit:target:{campaign_id}:{campaign_page}",
        )
    )
    return builder.as_markup()


def campaign_content_edit_cancel(campaign_id: int, page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="‹ Не менять",
                    callback_data=f"campaign:content:cancel:{campaign_id}:{page}",
                )
            ]
        ]
    )


def campaign_delete_confirmation(campaign_id: int, page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="× Да, удалить черновик",
                    callback_data=f"campaign:delete:confirm:{campaign_id}:{page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ Нет, оставить",
                    callback_data=f"campaign:details:{campaign_id}:{page}",
                )
            ],
        ]
    )


def target_lists_menu(page: Page[TargetListView]) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for item in page.items:
        builder.button(
            text=(
                f"≡ {_compact_button_label(item.name, 38)} "
                f"({item.approved_count}/{item.item_count})"
            ),
            callback_data=f"targetlist:details:{item.id}:{page.page}",
        )
    builder.adjust(1)
    _pagination(builder, "targetlists", page.page, page.pages)
    builder.row(
        InlineKeyboardButton(text="↓ Создать / импортировать", callback_data="target:import"),
        InlineKeyboardButton(text="⌕ Найти", callback_data="search:start:targetlists"),
    )
    builder.row(
        InlineKeyboardButton(
            text="↻ Обновить список",
            callback_data=f"menu:targetlists:{page.page}",
        )
    )
    builder.row(InlineKeyboardButton(text="‹ К чатам и спискам", callback_data="audiences:home"))
    return builder.as_markup()


def target_list_details_menu(
    target_list: TargetListView,
    page: int,
) -> InlineKeyboardMarkup:
    rows = [[InlineKeyboardButton(
        text=f"Чаты списка · {target_list.item_count}",
        callback_data=f"tlv:{target_list.id}:{page}:0",
    )]]
    import_export = [InlineKeyboardButton(
        text="＋ Добавить чаты", callback_data=f"targetlist:append:{target_list.id}:{page}",
    )]
    if target_list.item_count:
        import_export.append(InlineKeyboardButton(
            text="↓ Скачать TXT", callback_data=f"targetlist:export:{target_list.id}:{page}",
        ))
    rows.append(import_export)
    if target_list.approved_count:
        rows.append([InlineKeyboardButton(
            text=f"＋ Создать заказ · {target_list.approved_count} чатов",
            callback_data=f"targetlist:order:{target_list.id}:{page}",
        )])
    if target_list.disabled_count:
        rows.append([InlineKeyboardButton(
            text="› Включить доступные чаты",
            callback_data=f"targetlist:approve:{target_list.id}:{page}",
        )])
    if target_list.approved_count:
        rows.append([InlineKeyboardButton(
            text="Ⅱ Выключить все чаты",
            callback_data=f"targetlist:revoke:{target_list.id}:{page}",
        )])
    rows.extend([
        [InlineKeyboardButton(
            text="✎ Переименовать", callback_data=f"targetlist:rename:{target_list.id}:{page}",
        ), InlineKeyboardButton(
            text="× Удалить список", callback_data=f"targetlist:delete:ask:{target_list.id}:{page}",
        )],
        [InlineKeyboardButton(text="‹ К спискам чатов", callback_data=f"menu:targetlists:{page}")],
    ])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def target_list_targets_menu(
    target_list_id: int,
    list_page: int,
    page: Page[Target],
    *,
    filter_name: str = "all",
    target_list: TargetListView | None = None,
) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    counts = {
        "all": target_list.item_count if target_list is not None else None,
        "enabled": target_list.approved_count if target_list is not None else None,
        "disabled": target_list.disabled_count if target_list is not None else None,
        "bad": target_list.bad_count if target_list is not None else None,
        "problem": target_list.problem_count if target_list is not None else None,
        "groups": None,
        "channels": None,
    }

    def filter_button(value: str, label: str) -> InlineKeyboardButton:
        count = counts[value]
        suffix = f" {count}" if count is not None else ""
        return InlineKeyboardButton(
            text=("✓ " if filter_name == value else "") + label + suffix,
            callback_data=f"tlf:{target_list_id}:{list_page}:{value}:0",
        )

    builder.row(
        filter_button("all", "Все"),
        filter_button("enabled", "● Вкл."),
        filter_button("disabled", "Выкл."),
    )
    builder.row(
        filter_button("bad", "× Исключённые"),
        filter_button("problem", "× Ошибки"),
    )
    builder.row(filter_button("groups", "Группы"), filter_button("channels", "Каналы"))
    if target_list is not None and page.total:
        all_chats_buttons: list[InlineKeyboardButton] = []
        if target_list.disabled_count and filter_name not in {"enabled", "bad"}:
            all_chats_buttons.append(
                InlineKeyboardButton(
                    text=("› Включить весь список" if filter_name == "all"
                          else "› Включить по фильтру"),
                    callback_data=(
                        f"tlall:approve:{target_list_id}:{list_page}:{filter_name}:{page.page}"
                    ),
                )
            )
        if target_list.approved_count and filter_name not in {"disabled", "bad"}:
            all_chats_buttons.append(
                InlineKeyboardButton(
                    text=("Ⅱ Выключить весь список" if filter_name == "all"
                          else "Ⅱ Выключить по фильтру"),
                    callback_data=(
                        f"tlall:revoke:{target_list_id}:{list_page}:{filter_name}:{page.page}"
                    ),
                )
            )
        if all_chats_buttons:
            builder.row(*all_chats_buttons)
    for target in page.items:
        icon = target_status_icon(target)
        builder.row(
            InlineKeyboardButton(
                text=f"{icon} {_compact_button_label(target.title, 54)}",
                callback_data=(
                    f"tld:{target.id}:{target_list_id}:{list_page}:{page.page}:{filter_name}"
                ),
            )
        )
    if page.items:
        bulk_buttons: list[InlineKeyboardButton] = []
        if filter_name != "enabled":
            bulk_buttons.append(
                InlineKeyboardButton(
                    text="› Включить страницу",
                    callback_data=(
                        f"tlbulk:approve:{target_list_id}:{list_page}:{filter_name}:{page.page}"
                    ),
                )
            )
        if filter_name not in {"disabled", "bad"}:
            bulk_buttons.append(
                InlineKeyboardButton(
                    text="Ⅱ Выключить страницу",
                    callback_data=(
                        f"tlbulk:revoke:{target_list_id}:{list_page}:{filter_name}:{page.page}"
                    ),
                )
            )
        if bulk_buttons:
            builder.row(*bulk_buttons)
    builder.row(
        InlineKeyboardButton(
            text="⌕ Найти чат в списке",
            callback_data=f"tls:{target_list_id}:{list_page}:{filter_name}:{page.page}",
        )
    )
    if page.pages > 1:
        pagination: list[InlineKeyboardButton] = []
        if page.page > 1:
            pagination.append(
                InlineKeyboardButton(
                    text="‹‹",
                    callback_data=f"tlf:{target_list_id}:{list_page}:{filter_name}:0",
                )
            )
        if page.page > 0:
            pagination.append(
                InlineKeyboardButton(
                    text="‹",
                    callback_data=(
                        f"tlf:{target_list_id}:{list_page}:{filter_name}:{page.page - 1}"
                    ),
                )
            )
        pagination.append(
            InlineKeyboardButton(
                text=f"{page.page + 1} / {page.pages}",
                callback_data="noop",
            )
        )
        if page.page + 1 < page.pages:
            pagination.append(
                InlineKeyboardButton(
                    text="›",
                    callback_data=(
                        f"tlf:{target_list_id}:{list_page}:{filter_name}:{page.page + 1}"
                    ),
                )
            )
        if page.page < page.pages - 2:
            pagination.append(
                InlineKeyboardButton(
                    text="››",
                    callback_data=(
                        f"tlf:{target_list_id}:{list_page}:{filter_name}:{page.pages - 1}"
                    ),
                )
            )
        builder.row(*pagination)
        jumps: list[InlineKeyboardButton] = []
        if page.page > 10:
            jumps.append(
                InlineKeyboardButton(
                    text="−10 страниц",
                    callback_data=(
                        f"tlf:{target_list_id}:{list_page}:{filter_name}:{max(0, page.page - 10)}"
                    ),
                )
            )
        if page.page + 10 < page.pages - 1:
            jumps.append(
                InlineKeyboardButton(
                    text="+10 страниц",
                    callback_data=(
                        f"tlf:{target_list_id}:{list_page}:{filter_name}:"
                        f"{min(page.pages - 1, page.page + 10)}"
                    ),
                )
            )
        if jumps:
            builder.row(*jumps)
    builder.row(
        InlineKeyboardButton(
            text="‹ Карточка списка",
            callback_data=f"targetlist:details:{target_list_id}:{list_page}",
        )
    )
    return builder.as_markup()


def target_list_target_details_menu(
    target: Target,
    target_list_id: int,
    list_page: int,
    chat_page: int,
    filter_name: str = "all",
) -> InlineKeyboardMarkup:
    action = "revoke" if target.approved_by_operator else "approve"
    state_row = (
        [
            InlineKeyboardButton(
                text="× Автоматически исключён",
                callback_data="noop",
            )
        ]
        if target.quality_status == "bad"
        else [
            InlineKeyboardButton(
                text=(
                    "Ⅱ Не использовать чат" if target.approved_by_operator else "› Использовать чат"
                ),
                callback_data=(
                    f"tlt:{action}:{target.id}:{target_list_id}:{list_page}:{chat_page}"
                    f":{filter_name}"
                ),
            )
        ]
    )
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="◷ Интервал сообщений",
                    callback_data=(
                        f"tlcd:{target.id}:{target_list_id}:{list_page}:{chat_page}:{filter_name}"
                    ),
                )
            ],
            state_row,
            [
                InlineKeyboardButton(
                    text="− Убрать из этого списка",
                    callback_data=(
                        f"tlra:{target.id}:{target_list_id}:{list_page}:{chat_page}:{filter_name}"
                    ),
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ К чатам списка",
                    callback_data=(f"tlf:{target_list_id}:{list_page}:{filter_name}:{chat_page}"),
                )
            ],
        ]
    )


def target_list_target_remove_confirmation(
    target_id: int,
    target_list_id: int,
    list_page: int,
    chat_page: int,
    filter_name: str = "all",
) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="− Да, убрать из списка",
                    callback_data=(
                        f"tlrc:{target_id}:{target_list_id}:{list_page}:{chat_page}:{filter_name}"
                    ),
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ Нет, оставить",
                    callback_data=(
                        f"tld:{target_id}:{target_list_id}:{list_page}:{chat_page}:{filter_name}"
                    ),
                )
            ],
        ]
    )


def target_list_delete_confirmation(target_list_id: int, page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="× Да, удалить список",
                    callback_data=f"targetlist:delete:confirm:{target_list_id}:{page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ Нет, оставить",
                    callback_data=f"targetlist:details:{target_list_id}:{page}",
                )
            ],
        ]
    )


def templates_menu(page: Page[MessageTemplate]) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for template in page.items:
        builder.row(
            InlineKeyboardButton(
                text=f"{template.name}",
                callback_data=f"template:details:{template.id}:{page.page}",
            ),
            InlineKeyboardButton(
                text="Ⅱ Пауза" if template.enabled else "› Включить",
                callback_data=f"template:toggle:{template.id}:{page.page}",
            ),
        )
    builder.row(InlineKeyboardButton(text="＋ Создать шаблон", callback_data="template:add"))
    _pagination(builder, "templates", page.page, page.pages)
    builder.row(
        InlineKeyboardButton(text="↻ Обновить список", callback_data=f"menu:templates:{page.page}")
    )
    builder.row(InlineKeyboardButton(text="⌂ Главная", callback_data="menu:home"))
    return builder.as_markup()


def template_details_menu(
    template: MessageTemplate,
    page: int,
) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✎ Изменить тексты",
                    callback_data=f"template:edit:{template.id}:{page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="Ⅱ Пауза" if template.enabled else "› Включить",
                    callback_data=f"template:toggle:{template.id}:{page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="× Удалить шаблон",
                    callback_data=f"template:delete:ask:{template.id}:{page}",
                )
            ],
            [InlineKeyboardButton(text="‹ К шаблонам", callback_data=f"menu:templates:{page}")],
        ]
    )


def template_delete_confirmation(template_id: int, page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="× Да, удалить шаблон",
                    callback_data=f"template:delete:confirm:{template_id}:{page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ Нет, оставить",
                    callback_data=f"template:details:{template_id}:{page}",
                )
            ],
        ]
    )


def launches_menu(
    page: Page[LaunchView],
    *,
    archived: bool = False,
) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for launch in page.items:
        icon = _launch_icon(launch)
        result = (
            f"успешных шагов {launch.sent_publications}"
            if launch.smart_timer_mode
            else f"{launch.finished}/{launch.total}"
        )
        builder.row(
            InlineKeyboardButton(
                text=(f"{icon} {launch.campaign_name} · {result}"),
                callback_data=f"launch:details:{launch.anchor_run_id}:{page.page}",
            )
        )
    section = "archive" if archived else "runs"
    _pagination(builder, section, page.page, page.pages)
    builder.row(
        InlineKeyboardButton(
            text="↻ Обновить",
            callback_data=f"menu:{section}:{page.page}",
        ),
        InlineKeyboardButton(
            text="⌕ Найти рассылку",
            callback_data=f"search:start:{section}",
        ),
    )
    builder.row(
        InlineKeyboardButton(
            text="Работа и результаты" if archived else "≡ Архив результатов",
            callback_data="menu:runs:0" if archived else "menu:archive:0",
        )
    )
    builder.row(InlineKeyboardButton(text="⌂ Главная", callback_data="menu:home"))
    return builder.as_markup()


def search_prompt_menu(
    section: str,
    *,
    back_callback: str | None = None,
) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="‹ Вернуться к списку",
                    callback_data=back_callback or f"menu:{section}:0",
                )
            ]
        ]
    )


def search_results_menu(
    results: list[tuple[str, str]],
    *,
    section: str,
    new_search_callback: str | None = None,
    back_callback: str | None = None,
) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for label, callback_data in results:
        compact = label if len(label) <= 60 else f"{label[:57]}…"
        builder.row(InlineKeyboardButton(text=compact, callback_data=callback_data))
    builder.row(
        InlineKeyboardButton(
            text="⌕ Новый поиск",
            callback_data=new_search_callback or f"search:start:{section}",
        )
    )
    builder.row(
        InlineKeyboardButton(
            text="‹ Вернуться к списку",
            callback_data=back_callback or f"menu:{section}:0",
        )
    )
    return builder.as_markup()


def launch_details_menu(launch: LaunchView, page: int) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton(
                text="↻ Обновить отчёт",
                callback_data=f"launch:details:{launch.anchor_run_id}:{page}",
            ),
            InlineKeyboardButton(
                text="Настройки рассылки",
                callback_data=f"campaign:details:{launch.campaign_id}:0",
            ),
        ]
    ]
    if launch.archived:
        rows.append(
            [
                InlineKeyboardButton(
                    text="↻ Вернуть в результаты",
                    callback_data=f"launch:restore:{launch.anchor_run_id}:{page}",
                )
            ]
        )
    elif launch.pending_work:
        rows.append(
            [
                InlineKeyboardButton(
                    text=(
                        f"Ⅱ Остановить отправку ({launch.pending_work})"
                        if launch.active
                        else f"Ⅱ Остановить реакции ({launch.reaction_active})"
                    ),
                    callback_data=f"launch:cancel:ask:{launch.anchor_run_id}:{page}",
                )
            ]
        )
        if launch.active and launch.mode.value == "broadcast":
            rows.append(
                [
                    InlineKeyboardButton(
                        text="✎ Изменить будущие посты",
                        callback_data=f"launch:edit:text:{launch.anchor_run_id}:{page}",
                    )
                ]
            )
        if launch.active and launch.smart_timer_mode:
            rows.append(
                [
                    InlineKeyboardButton(
                        text="Порог новых сообщений",
                        callback_data=(f"launch:edit:depth:{launch.anchor_run_id}:{page}"),
                    ),
                    InlineKeyboardButton(
                        text="◷ Работать ещё",
                        callback_data=(f"launch:edit:duration:{launch.anchor_run_id}:{page}"),
                    ),
                ]
            )
            rows.append(
                [
                    InlineKeyboardButton(
                        text="⏱ Резервный интервал",
                        callback_data=(f"launch:edit:interval:{launch.anchor_run_id}:{page}"),
                    ),
                    InlineKeyboardButton(
                        text="◷ Тайм-аут повтора",
                        callback_data=(f"launch:edit:maxwait:{launch.anchor_run_id}:{page}"),
                    ),
                ]
            )
    if launch.retryable_failed and not launch.archived:
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"↻ Повторить неотправленные ({launch.retryable_failed})",
                    callback_data=f"launch:retry:ask:{launch.anchor_run_id}:{page}",
                )
            ]
        )
    if not launch.pending_work and not launch.archived:
        rows.append(
            [
                InlineKeyboardButton(
                    text="Убрать из результатов",
                    callback_data=f"launch:archive:{launch.anchor_run_id}:{page}",
                )
            ]
        )
    rows.append(
        [
            InlineKeyboardButton(
                text="‹ К работе и результатам",
                callback_data=(f"menu:archive:{page}" if launch.archived else f"menu:runs:{page}"),
            )
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def launch_edit_cancel(anchor_run_id: int, page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="‹ Не менять",
                    callback_data=f"launch:edit:cancel:{anchor_run_id}:{page}",
                )
            ]
        ]
    )


def launch_cancel_confirmation(anchor_run_id: int, page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="Ⅱ Да, остановить отправку",
                    callback_data=f"launch:cancel:confirm:{anchor_run_id}:{page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ Нет, продолжить",
                    callback_data=f"launch:details:{anchor_run_id}:{page}",
                )
            ],
        ]
    )


def launch_retry_confirmation(anchor_run_id: int, page: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="↻ Да, повторить ошибки",
                    callback_data=f"launch:retry:confirm:{anchor_run_id}:{page}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ Нет, вернуться",
                    callback_data=f"launch:details:{anchor_run_id}:{page}",
                )
            ],
        ]
    )


def template_edit_confirmation() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✓ Сохранить изменения", callback_data="template:edit:save"
                )
            ],
            [InlineKeyboardButton(text="× Отменить изменения", callback_data="fsm:cancel")],
        ]
    )


def runs_menu(page: Page[CampaignRun]) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for run in page.items:
        row = [
            InlineKeyboardButton(
                text=f"#{run.id} · {_run_status_label(run.status.value)}",
                callback_data=f"run:details:{run.id}:{page.page}",
            )
        ]
        if run.status in {RunStatus.QUEUED, RunStatus.RUNNING}:
            row.append(
                InlineKeyboardButton(
                    text="Ⅱ Стоп", callback_data=f"run:cancel:{run.id}:{page.page}"
                )
            )
        builder.row(*row)
    _pagination(builder, "runs", page.page, page.pages)
    builder.row(
        InlineKeyboardButton(text="↻ Обновить список", callback_data=f"menu:runs:{page.page}")
    )
    builder.row(InlineKeyboardButton(text="⌂ Главная", callback_data="menu:home"))
    return builder.as_markup()


def audit_menu(page: Page[object]) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    _pagination(builder, "audit", page.page, page.pages)
    builder.row(InlineKeyboardButton(text="⌂ Главная", callback_data="menu:home"))
    return builder.as_markup()


def settings_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="Резервная копия",
                    callback_data="maintenance:backup",
                ),
                InlineKeyboardButton(text="⌕ Диагностика", callback_data="maintenance:doctor"),
            ],
            [
                InlineKeyboardButton(
                    text="Ⅱ Остановить все отправки", callback_data="queue:stopall:ask"
                )
            ],
            [InlineKeyboardButton(text="Журнал действий", callback_data="menu:audit:0")],
            [InlineKeyboardButton(text="↻ Обновить", callback_data="menu:settings")],
            [InlineKeyboardButton(text="⌂ Главная", callback_data="menu:home")],
        ]
    )


def stop_all_confirmation() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="Ⅱ Да, остановить всё", callback_data="queue:stopall:confirm"
                )
            ],
            [InlineKeyboardButton(text="‹ Нет, вернуться", callback_data="menu:settings")],
        ]
    )


def campaign_stop_all_confirmation() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="Ⅱ Да, остановить публикации", callback_data="campaign:stopall:confirm"
                )
            ],
            [
                InlineKeyboardButton(
                    text="‹ Нет, вернуться к рассылкам", callback_data="menu:campaigns:0"
                )
            ],
        ]
    )


def cancel_menu(cancel_callback: str = "fsm:cancel") -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="× Отмена", callback_data=cancel_callback)]]
    )


def ownership_confirmation() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✓ Да, принадлежит мне", callback_data="account:confirm:yes"
                )
            ],
            [InlineKeyboardButton(text="× Отмена", callback_data="fsm:cancel")],
        ]
    )


def account_picker(
    accounts: list[Account],
    role: str,
    *,
    cancel_callback: str = "fsm:cancel",
) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for account in accounts:
        builder.button(
            text=f"{_account_icon(account)} {account.label}",
            callback_data=f"campaign:pick:{role}:{account.id}",
        )
    builder.adjust(1)
    builder.row(InlineKeyboardButton(text="‹ Назад", callback_data=cancel_callback))
    return builder.as_markup()


def target_folder_account_picker(
    accounts: list[Account],
    *,
    page: int = 0,
    page_size: int = 7,
) -> InlineKeyboardMarkup:
    """Choose the account used to preview a shared Telegram folder.

    Archive imports can create large account pools, so the picker must stay below
    Telegram's practical inline-keyboard limits and remain usable on mobile.
    """

    builder = InlineKeyboardBuilder()
    safe_page_size = max(1, int(page_size))
    pages = max(1, (len(accounts) + safe_page_size - 1) // safe_page_size)
    active_page = min(max(0, int(page)), pages - 1)
    start = active_page * safe_page_size
    for account in accounts[start : start + safe_page_size]:
        builder.button(
            text=f"{_account_icon(account)} {account.label}",
            callback_data=f"target:folder:account:{account.id}",
        )
    builder.adjust(1)
    if pages > 1:
        navigation: list[InlineKeyboardButton] = []
        if active_page > 0:
            navigation.append(
                InlineKeyboardButton(
                    text="‹",
                    callback_data=f"target:folder:accounts:page:{active_page - 1}",
                )
            )
        navigation.append(
            InlineKeyboardButton(
                text=f"{active_page + 1}/{pages}",
                callback_data=f"target:folder:accounts:page:{active_page}",
            )
        )
        if active_page + 1 < pages:
            navigation.append(
                InlineKeyboardButton(
                    text="›",
                    callback_data=f"target:folder:accounts:page:{active_page + 1}",
                )
            )
        builder.row(*navigation)
    builder.row(InlineKeyboardButton(text="× Отмена", callback_data="fsm:cancel"))
    return builder.as_markup()


def campaign_sender_picker(
    accounts: list[Account],
    selected_ids: set[int],
    *,
    cancel_callback: str = "fsm:cancel",
) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for account in accounts:
        marker = "✓" if account.id in selected_ids else "○"
        builder.button(
            text=f"{marker} {account.label}",
            callback_data=f"campaign:sender:toggle:{account.id}",
        )
    builder.adjust(1)
    builder.row(
        InlineKeyboardButton(text="✓ Выбрать все", callback_data="campaign:sender:all"),
        InlineKeyboardButton(text="× Снять все", callback_data="campaign:sender:clear"),
    )
    builder.row(
        InlineKeyboardButton(
            text=f"✓ Продолжить ({len(selected_ids)})",
            callback_data="campaign:sender:done",
        )
    )
    builder.row(InlineKeyboardButton(text="× Отмена", callback_data=cancel_callback))
    return builder.as_markup()


def target_picker(targets: list[Target]) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for target in targets:
        builder.button(text=f"◎ {target.title}", callback_data=f"campaign:pick:target:{target.id}")
    builder.adjust(1)
    builder.row(InlineKeyboardButton(text="× Отмена", callback_data="fsm:cancel"))
    return builder.as_markup()


def campaign_target_picker(
    targets_page: Page[Target] | list[Target],
    target_lists: list[TargetListView],
) -> InlineKeyboardMarkup:
    if isinstance(targets_page, list):
        targets_page = Page(
            items=targets_page,
            page=0,
            page_size=len(targets_page) or 1,
            total=len(targets_page),
        )
    builder = InlineKeyboardBuilder()
    for target_list in target_lists:
        builder.button(
            text=f"{target_list.name} ({target_list.approved_count})",
            callback_data=f"campaign:pick:targetlist:{target_list.id}",
        )
    for target in targets_page.items:
        builder.button(text=f"◎ {target.title}", callback_data=f"campaign:pick:target:{target.id}")
    builder.adjust(1)
    if targets_page.pages > 1:
        pagination: list[InlineKeyboardButton] = []
        if targets_page.page > 0:
            pagination.append(
                InlineKeyboardButton(
                    text="‹",
                    callback_data=f"campaign:pick:page:{targets_page.page - 1}",
                )
            )
        pagination.append(
            InlineKeyboardButton(
                text=f"{targets_page.page + 1}/{targets_page.pages}",
                callback_data="noop",
            )
        )
        if targets_page.page + 1 < targets_page.pages:
            pagination.append(
                InlineKeyboardButton(
                    text="›",
                    callback_data=f"campaign:pick:page:{targets_page.page + 1}",
                )
            )
        builder.row(*pagination)
    builder.row(InlineKeyboardButton(text="× Отмена", callback_data="fsm:cancel"))
    return builder.as_markup()


def campaign_audience_source_menu(
    *,
    standalone_count: int,
    list_count: int,
) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    if list_count:
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"Выбрать список · {list_count}",
                    callback_data="campaign:targetsource:lists:0",
                )
            ]
        )
    if standalone_count:
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"· Выбрать отдельный чат · {standalone_count}",
                    callback_data="campaign:targetsource:chats:0",
                )
            ]
        )
    rows.append([InlineKeyboardButton(text="× Отмена", callback_data="fsm:cancel")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def campaign_standalone_target_picker(page: Page[Target]) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for target in page.items:
        builder.button(
            text=f"· {_compact_button_label(target.title, 54)}",
            callback_data=f"campaign:pick:target:{target.id}",
        )
    builder.adjust(1)
    _campaign_audience_pagination(builder, "chats", page.page, page.pages)
    builder.row(
        InlineKeyboardButton(
            text="⌕ Найти чат",
            callback_data="campaign:targetsearch:chats",
        )
    )
    builder.row(
        InlineKeyboardButton(
            text="‹ К выбору аудитории",
            callback_data="campaign:targetsource:home:0",
        )
    )
    return builder.as_markup()


def campaign_target_list_picker(page: Page[TargetListView]) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for target_list in page.items:
        builder.button(
            text=(
                f"≡ {_compact_button_label(target_list.name, 38)} · "
                f"{target_list.approved_count} чатов"
            ),
            callback_data=f"campaign:pick:targetlist:{target_list.id}",
        )
    builder.adjust(1)
    _campaign_audience_pagination(builder, "lists", page.page, page.pages)
    builder.row(
        InlineKeyboardButton(
            text="⌕ Найти список",
            callback_data="campaign:targetsearch:lists",
        )
    )
    builder.row(
        InlineKeyboardButton(
            text="‹ К выбору аудитории",
            callback_data="campaign:targetsource:home:0",
        )
    )
    return builder.as_markup()


def _campaign_audience_pagination(
    builder: InlineKeyboardBuilder,
    kind: str,
    page: int,
    pages: int,
) -> None:
    if pages <= 1:
        return
    row: list[InlineKeyboardButton] = []
    if page > 1:
        row.append(
            InlineKeyboardButton(
                text="‹‹",
                callback_data=f"campaign:targetsource:{kind}:0",
            )
        )
    if page > 0:
        row.append(
            InlineKeyboardButton(
                text="‹",
                callback_data=f"campaign:targetsource:{kind}:{page - 1}",
            )
        )
    row.append(InlineKeyboardButton(text=f"{page + 1} / {pages}", callback_data="noop"))
    if page + 1 < pages:
        row.append(
            InlineKeyboardButton(
                text="›",
                callback_data=f"campaign:targetsource:{kind}:{page + 1}",
            )
        )
    if page < pages - 2:
        row.append(
            InlineKeyboardButton(
                text="››",
                callback_data=f"campaign:targetsource:{kind}:{pages - 1}",
            )
        )
    builder.row(*row)


def template_picker(templates: list[MessageTemplate]) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for template in templates:
        builder.button(
            text=template.name,
            callback_data=f"campaign:pick:template:{template.id}",
        )
    builder.adjust(1)
    builder.row(
        InlineKeyboardButton(
            text="✎ Ввести тексты вручную", callback_data="campaign:pick:template:manual"
        )
    )
    builder.row(InlineKeyboardButton(text="× Отмена", callback_data="fsm:cancel"))
    return builder.as_markup()


def template_confirmation() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="✓ Сохранить текст", callback_data="template:confirm")],
            [InlineKeyboardButton(text="× Отмена", callback_data="fsm:cancel")],
        ]
    )


def campaign_mode_picker() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="Рассылка",
                    callback_data="campaign:pick:mode:broadcast",
                )
            ],
            [
                InlineKeyboardButton(
                    text="↳ Диалог",
                    callback_data="campaign:pick:mode:dialogue",
                )
            ],
            [InlineKeyboardButton(text="× Отмена", callback_data="fsm:cancel")],
        ]
    )


def campaign_repeat_mode_picker() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="Одноразовая · один пост в чат",
                    callback_data="campaign:repeat:once",
                )
            ],
            [
                InlineKeyboardButton(
                    text="↻ Умная непрерывная",
                    callback_data="campaign:repeat:smart",
                )
            ],
            [InlineKeyboardButton(text="× Отмена", callback_data="fsm:cancel")],
        ]
    )


def campaign_one_off_window_presets() -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for hours, label in [
        (0, "↗ Сразу"),
        (1, "1 ч"),
        (6, "6 ч"),
        (12, "12 ч"),
        (24, "24 ч"),
        (72, "3 суток"),
        (168, "7 суток"),
    ]:
        builder.button(
            text=label,
            callback_data=f"campaign:once:window:{hours}",
        )
    builder.adjust(1, 3, 3)
    builder.row(InlineKeyboardButton(text="× Отмена", callback_data="fsm:cancel"))
    return builder.as_markup()


def campaign_smart_duration_presets(
    *,
    cancel_callback: str = "fsm:cancel",
) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for hours, label in [
        (0, "∞ До остановки"),
        (1, "1 ч"),
        (6, "6 ч"),
        (12, "12 ч"),
        (24, "24 ч"),
        (48, "2 суток"),
        (72, "3 суток"),
        (168, "7 суток"),
    ]:
        builder.button(
            text=label,
            callback_data=f"campaign:smart:duration:{hours}",
        )
    builder.adjust(1, 3, 3)
    builder.row(InlineKeyboardButton(text="× Отмена", callback_data=cancel_callback))
    return builder.as_markup()


def campaign_smart_interval_presets(
    *,
    cancel_callback: str = "fsm:cancel",
) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for minutes, label in [
        (3, "3 мин"),
        (5, "☆ 5 мин · активная"),
        (10, "10 мин"),
        (15, "15 мин"),
        (30, "30 мин"),
        (60, "1 ч"),
        (180, "3 ч"),
        (360, "6 ч"),
        (1440, "24 ч"),
    ]:
        builder.button(
            text=label,
            callback_data=f"campaign:smart:interval:{minutes}",
        )
    builder.adjust(2, 1, 3, 2)
    builder.row(InlineKeyboardButton(text="× Отмена", callback_data=cancel_callback))
    return builder.as_markup()


def campaign_repeat_interval_presets(prefix: str) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for minutes, label in [
        (1, "⏱ По таймеру чата"),
        (30, "30 мин"),
        (60, "1 ч"),
        (120, "2 ч"),
        (360, "6 ч"),
        (720, "12 ч"),
        (1440, "24 ч"),
    ]:
        builder.button(
            text=label,
            callback_data=f"{prefix}:interval:{minutes}",
        )
    builder.adjust(1, 3, 3)
    cancel = "cschedule:cancel" if prefix == "cschedule" else "fsm:cancel"
    builder.row(InlineKeyboardButton(text="× Отмена", callback_data=cancel))
    return builder.as_markup()


def campaign_repeat_count_presets(prefix: str) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    for count in (2, 3, 6, 12, 24):
        builder.button(
            text=str(count),
            callback_data=f"{prefix}:count:{count}",
        )
    builder.adjust(5)
    cancel = "cschedule:cancel" if prefix == "cschedule" else "fsm:cancel"
    builder.row(InlineKeyboardButton(text="× Отмена", callback_data=cancel))
    return builder.as_markup()


def campaign_schedule_mode_picker(
    *,
    smart_timer_mode: bool = False,
    allow_finite_repeats: bool = True,
) -> InlineKeyboardMarkup:
    rows = [
        [
            InlineKeyboardButton(
                text="1 Сделать одноразовой",
                callback_data="cschedule:once",
            )
        ]
    ]
    if not smart_timer_mode and allow_finite_repeats:
        rows.append(
            [
                InlineKeyboardButton(
                    text="↻ Настроить конечные повторы",
                    callback_data="cschedule:smart",
                )
            ]
        )
    rows.extend(
        [
            [
                InlineKeyboardButton(
                    text=(
                        "↻ Изменить умную рассылку"
                        if smart_timer_mode
                        else "↻ Сделать умной непрерывной"
                    ),
                    callback_data="cschedule:continuous",
                )
            ],
            [InlineKeyboardButton(text="× Отмена", callback_data="cschedule:cancel")],
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def dialogue_chain_menu(
    step_count: int,
    *,
    cancel_callback: str = "fsm:cancel",
) -> InlineKeyboardMarkup:
    rows = [
        [
            InlineKeyboardButton(
                text="＋ Добавить сообщение",
                callback_data="campaign:chain:add",
            )
        ]
    ]
    if step_count > 0:
        rows.append(
            [
                InlineKeyboardButton(
                    text="↩️ Удалить последнее",
                    callback_data="campaign:chain:remove",
                )
            ]
        )
    rows.extend(
        [
            [
                InlineKeyboardButton(
                    text=f"✓ Цепочка готова · {step_count} сообщений",
                    callback_data="campaign:chain:done",
                )
            ],
            [InlineKeyboardButton(text="× Отмена", callback_data=cancel_callback)],
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def campaign_confirmation() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✓ Сохранить и открыть список",
                    callback_data="campaign:confirm",
                )
            ],
            [InlineKeyboardButton(text="× Отмена", callback_data="fsm:cancel")],
        ]
    )


def campaign_run_confirmation(
    campaign_id: int,
    page: int,
    *,
    ready_targets: int | None = None,
    schedule_after_cooldown: bool = False,
    launch_token: str | None = None,
) -> InlineKeyboardMarkup:
    token = launch_token or uuid4().hex[:12]
    queue_label = (
        f"↗ Подтвердить запуск готовых направлений ({ready_targets})"
        if ready_targets is not None
        else "↗ Подтвердить запуск"
    )
    rows: list[list[InlineKeyboardButton]] = []
    if schedule_after_cooldown:
        rows.append(
            [
                InlineKeyboardButton(
                    text="◷ Запланировать после безопасной паузы",
                    callback_data=f"campaign:run:deferred:{campaign_id}:{page}:{token}",
                )
            ]
        )
    else:
        rows.append(
            [
                InlineKeyboardButton(
                    text=queue_label,
                    callback_data=f"campaign:run:confirm:{campaign_id}:{page}:{token}",
                )
            ]
        )
    rows.append(
        [
            InlineKeyboardButton(
                text="‹ К настройкам рассылки",
                callback_data=f"campaign:details:{campaign_id}:{page}",
            )
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def run_details_menu(run: CampaignRun, page: int) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    if run.status in {RunStatus.QUEUED, RunStatus.RUNNING}:
        rows.append(
            [
                InlineKeyboardButton(
                    text="Ⅱ Остановить", callback_data=f"run:cancel:{run.id}:{page}"
                )
            ]
        )
    rows.append(
        [InlineKeyboardButton(text="‹ К работе и результатам", callback_data=f"menu:runs:{page}")]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _pagination(builder: InlineKeyboardBuilder, section: str, page: int, pages: int) -> None:
    if pages <= 1:
        return
    navigation: list[InlineKeyboardButton] = []
    if page > 0:
        navigation.append(
            InlineKeyboardButton(text="‹", callback_data=f"menu:{section}:{page - 1}")
        )
    navigation.append(InlineKeyboardButton(text=f"{page + 1} / {pages}", callback_data="noop"))
    if page + 1 < pages:
        navigation.append(
            InlineKeyboardButton(text="›", callback_data=f"menu:{section}:{page + 1}")
        )
    builder.row(*navigation)
    jumps: list[InlineKeyboardButton] = []
    if page > 1:
        jumps.append(InlineKeyboardButton(text="‹‹ В начало", callback_data=f"menu:{section}:0"))
    if page > 10:
        jumps.append(
            InlineKeyboardButton(
                text="−10",
                callback_data=f"menu:{section}:{max(0, page - 10)}",
            )
        )
    if page + 10 < pages - 1:
        jumps.append(
            InlineKeyboardButton(
                text="+10",
                callback_data=f"menu:{section}:{min(pages - 1, page + 10)}",
            )
        )
    if page < pages - 2:
        jumps.append(
            InlineKeyboardButton(
                text="В конец ››",
                callback_data=f"menu:{section}:{pages - 1}",
            )
        )
    if jumps:
        builder.row(*jumps)


def _proxy_pagination(builder: InlineKeyboardBuilder, page: ProxyPage) -> None:
    if page.pages <= 1:
        return

    def callback_for(target_page: int) -> str:
        return (
            f"proxy:groupfilter:{page.group_id}:{target_page}"
            if page.group_id is not None
            else f"proxy:list:{page.filter_name.value}:{target_page}"
        )

    navigation: list[InlineKeyboardButton] = []
    if page.page > 0:
        navigation.append(InlineKeyboardButton(text="‹", callback_data=callback_for(page.page - 1)))
    navigation.append(
        InlineKeyboardButton(text=f"{page.page + 1} / {page.pages}", callback_data="noop")
    )
    if page.page + 1 < page.pages:
        navigation.append(InlineKeyboardButton(text="›", callback_data=callback_for(page.page + 1)))
    builder.row(*navigation)
    jumps: list[InlineKeyboardButton] = []
    if page.page > 1:
        jumps.append(InlineKeyboardButton(text="‹‹ В начало", callback_data=callback_for(0)))
    if page.page > 10:
        jumps.append(
            InlineKeyboardButton(
                text="−10",
                callback_data=callback_for(max(0, page.page - 10)),
            )
        )
    if page.page + 10 < page.pages - 1:
        jumps.append(
            InlineKeyboardButton(
                text="+10",
                callback_data=callback_for(min(page.pages - 1, page.page + 10)),
            )
        )
    if page.page < page.pages - 2:
        jumps.append(
            InlineKeyboardButton(text="В конец ››", callback_data=callback_for(page.pages - 1))
        )
    if jumps:
        builder.row(*jumps)


def _run_status_label(value: str) -> str:
    return {
        "queued": "ожидает",
        "running": "в работе",
        "succeeded": "готово",
        "failed": "ошибка",
        "cancelled": "отменён",
    }[value]


def _launch_icon(launch: LaunchView) -> str:
    if launch.running:
        return "↻"
    if launch.queued:
        return "◷"
    if launch.failed:
        return "×"
    if launch.succeeded == launch.total:
        return "✓"
    if launch.cancelled == launch.total:
        return "×"
    return "◷"


# All keyboard factories share the same navigation vocabulary. Applying this at
# the module boundary also covers rarely opened maintenance screens without
# changing callback identifiers or the underlying workflow.
for _factory_name, _factory in tuple(globals().items()):
    if (
        not _factory_name.startswith("_")
        and callable(_factory)
        and _factory_name.endswith(("menu", "picker", "confirmation", "presets", "cancel", "back"))
    ):
        globals()[_factory_name] = themed_keyboard(_factory)
