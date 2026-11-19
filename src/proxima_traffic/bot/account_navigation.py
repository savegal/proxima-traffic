"""Carry the account list scope in the visible panel, including after restart."""

import re

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

_LIST_RETURN = re.compile(r"^account:browse:[a-z]:(?:all|\d+):\d+$")


def account_list_return(markup: object) -> str | None:
    if not isinstance(markup, InlineKeyboardMarkup):
        return None
    for row in reversed(markup.inline_keyboard):
        for button in row:
            if _LIST_RETURN.fullmatch(button.callback_data or ""):
                return button.callback_data
    return None


def preserve_account_navigation(markup: object, return_to: str | None) -> object:
    if (
        not isinstance(markup, InlineKeyboardMarkup)
        or not return_to
        or not _LIST_RETURN.fullmatch(return_to)
    ):
        return markup
    scope = return_to.removeprefix("account:browse:")
    rows = []
    for row in markup.inline_keyboard:
        buttons = []
        for button in row:
            callback = button.callback_data or ""
            if callback.startswith("menu:accounts:"):
                callback = return_to
            elif re.fullmatch(r"account:details:\d+:\d+", callback):
                callback = f"account:view:{callback.split(':')[2]}:{scope}"
            elif re.fullmatch(r"account:membership:\d+:[a-z]:(?:all|\d+):\d+", callback):
                callback = f"account:membership:{callback.split(':')[2]}:{scope}"
            buttons.append(button.model_copy(update={"callback_data": callback or None}))
        rows.append(buttons)
    result = markup.model_copy(update={"inline_keyboard": rows})
    if account_list_return(result) is None:
        rows.append([InlineKeyboardButton(text="‹ К списку аккаунтов", callback_data=return_to)])
    return result
