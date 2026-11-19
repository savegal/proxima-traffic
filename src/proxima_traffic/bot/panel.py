"""Keep wizard replies in their original panel and recover deleted screens."""

import asyncio
from collections.abc import Callable
from contextvars import ContextVar

from aiogram.exceptions import TelegramBadRequest, TelegramNetworkError, TelegramRetryAfter
from aiogram.fsm.context import FSMContext
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup, Message

from proxima_traffic.bot.ui import fit_panel_text, polish_markup

input_panel_origin: ContextVar[tuple[int, int] | None] = ContextVar(
    "input_panel_origin", default=None
)
current_panel_state: ContextVar[FSMContext | None] = ContextVar("current_panel_state", default=None)
PANEL_EDIT_TIMEOUT_SECONDS = 8.0


async def edit_panel_message(
    message: Message,
    text: str,
    reply_markup: InlineKeyboardMarkup | None,
    *,
    is_current: Callable[[], bool],
) -> bool:
    """Retry an idempotent screen edit once, while newer clicks keep priority."""

    for attempt in range(2):
        if not is_current():
            return False
        try:
            async with asyncio.timeout(PANEL_EDIT_TIMEOUT_SECONDS):
                await message.edit_text(text, reply_markup=reply_markup)
            return True
        except TelegramBadRequest as exc:
            if "message is not modified" in str(exc).lower():
                return True
            if not screen_is_uneditable(exc):
                raise
            if not is_current():
                return False
            async with asyncio.timeout(PANEL_EDIT_TIMEOUT_SECONDS):
                restored = await message.answer(text, reply_markup=reply_markup)
            if isinstance(restored, Message):
                await remember_recovered_panel(restored)
            return True
        except TelegramRetryAfter as exc:
            if attempt or exc.retry_after > 2:
                raise
            await asyncio.sleep(exc.retry_after)
        except (TelegramNetworkError, TimeoutError):
            if attempt:
                raise
    return False


async def remember_recovered_panel(message: Message) -> None:
    state = current_panel_state.get()
    if state is not None and await state.get_state() is not None:
        await state.update_data(
            origin_chat_id=message.chat.id, origin_message_id=message.message_id
        )


def screen_is_uneditable(exception: TelegramBadRequest) -> bool:
    message = str(exception).lower()
    return any(
        reason in message
        for reason in (
            "message to edit not found",
            "message can't be edited",
            "message can not be edited",
            "message_id_invalid",
        )
    )


async def answer_panel_input(
    message: Message,
    state: FSMContext,
    text: str,
    *,
    reply_markup: InlineKeyboardMarkup | None = None,
) -> Message:
    """Update the wizard, including its final reply after the FSM is cleared."""

    data = await state.get_data()
    origin = input_panel_origin.get()
    if data.get("origin_chat_id") is not None and data.get("origin_message_id") is not None:
        origin = int(data["origin_chat_id"]), int(data["origin_message_id"])
    text = fit_panel_text(text)
    if reply_markup is None and await state.get_state() is not None:
        reply_markup = InlineKeyboardMarkup(
            inline_keyboard=[[InlineKeyboardButton(text="× Отменить", callback_data="fsm:cancel")]]
        )
    if reply_markup is not None:
        reply_markup = polish_markup(reply_markup)
    if origin is not None and origin[0] == message.chat.id:
        try:
            result = await message.bot.edit_message_text(
                chat_id=origin[0],
                message_id=origin[1],
                text=text,
                reply_markup=reply_markup,
            )
            if isinstance(result, Message):
                return result
        except TelegramBadRequest as exc:
            if "message is not modified" in str(exc).lower():
                return message.model_copy(update={"message_id": origin[1], "text": text})
            if not screen_is_uneditable(exc):
                raise
    result = await message.answer(text, reply_markup=reply_markup)
    if isinstance(result, Message):
        input_panel_origin.set((result.chat.id, result.message_id))
        if await state.get_state() is not None:
            await state.update_data(
                origin_chat_id=result.chat.id,
                origin_message_id=result.message_id,
            )
    return result
