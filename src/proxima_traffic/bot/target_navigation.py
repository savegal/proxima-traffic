"""Keep the standalone chat filter when opening, editing and removing a target."""

import re

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

_RETURN = re.compile(r"^target:list:(all|groups|channels|unknown|enabled|disabled|problem):\d+$")


def target_list_return(markup: object) -> str | None:
    if isinstance(markup, InlineKeyboardMarkup):
        for row in reversed(markup.inline_keyboard):
            for button in row:
                if _RETURN.fullmatch(button.callback_data or ""):
                    return button.callback_data
    return None


def preserve_target_navigation(markup: object, return_to: str | None) -> object:
    if (
        not isinstance(markup, InlineKeyboardMarkup)
        or not return_to
        or not _RETURN.fullmatch(return_to)
    ):
        return markup
    rows = []
    for row in markup.inline_keyboard:
        rows.append([
            button.model_copy(update={"callback_data": return_to})
            if (button.callback_data or "").startswith("menu:targets:") else button
            for button in row
        ])
    result = markup.model_copy(update={"inline_keyboard": rows})
    if target_list_return(result) is None:
        rows.append([InlineKeyboardButton(text="‹ К чатам", callback_data=return_to)])
    return result.model_copy(update={"inline_keyboard": rows})
