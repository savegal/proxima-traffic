"""Old panels must not mutate a newer wizard at the same FSM step."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiogram import Bot, Router
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import CallbackQuery, Chat, Message, Update, User

from proxima_traffic.bot import app as bot_app
from proxima_traffic.bot import handlers
from proxima_traffic.bot.states import (
    DirectCampaignCreateState,
    OrderDraftState,
    StoryTaggingCreateState,
    StoryViewerCreateState,
)
from proxima_traffic.bot.story_tagging_ui import process_story_name
from proxima_traffic.bot.story_viewer_ui import handle_story_viewer_name_input
from proxima_traffic.models import utc_now


@pytest.mark.parametrize(
    "payload, wizard_state",
    [
        ("dm:new:account:3", DirectCampaignCreateState.accounts),
        ("fsm:cancel", DirectCampaignCreateState.accounts),
        ("order:cancel", OrderDraftState.action),
        ("order:back", OrderDraftState.name),
    ],
)
async def test_stale_panel_cannot_change_or_clear_current_draft(monkeypatch, payload, wizard_state):
    router = Router()
    router.callback_query.handlers = list(handlers.router.callback_query.handlers)
    monkeypatch.setattr(bot_app, "router", router)
    storage = MemoryStorage()
    dispatcher = bot_app.create_dispatcher(frozenset({7}), storage=storage)
    bot = Bot("123456:test-control-panel-token")
    state = FSMContext(storage, StorageKey(bot_id=123456, chat_id=7, user_id=7))
    await state.set_state(wizard_state)
    draft = {
        "origin_chat_id": 7,
        "origin_message_id": 99,
        "direct_account_ids": [1],
        "order_draft_active": True,
        "order_name": "Current draft",
    }
    await state.set_data(draft)
    answer = AsyncMock()
    monkeypatch.setattr(CallbackQuery, "answer", answer)
    monkeypatch.setattr(handlers, "_show_direct_account_picker", AsyncMock())
    monkeypatch.setattr(handlers, "_show_order_draft", AsyncMock())
    monkeypatch.setattr(handlers, "_edit_callback", AsyncMock())
    monkeypatch.setattr(handlers, "_dashboard", lambda *args: "Dashboard")
    callback = CallbackQuery(
        id="stale-panel",
        from_user=User(id=7, is_bot=False, first_name="Admin"),
        chat_instance="test",
        data=payload,
        message=Message(message_id=11, date=utc_now(), chat=Chat(id=7, type="private")),
    )
    try:
        await dispatcher.feed_update(
            bot,
            Update(update_id=1, callback_query=callback),
            repository=SimpleNamespace(dashboard=AsyncMock()),
            settings=SimpleNamespace(),
            worker_supervisor=object(),
        )
        assert await state.get_state() == wizard_state.state
        assert await state.get_data() == draft
        assert answer.call_args.kwargs["show_alert"] is True
        handlers._show_direct_account_picker.assert_not_awaited()
        handlers._show_order_draft.assert_not_awaited()
    finally:
        await dispatcher.fsm.close()
        await bot.session.close()


@pytest.mark.parametrize(
    "handler, states",
    [(process_story_name, StoryTaggingCreateState),
     (handle_story_viewer_name_input, StoryViewerCreateState)],
)
@pytest.mark.parametrize(
    "name, list_count", [("Story campaign", 1), ("Story campaign", 2), ("x", 1)]
)
async def test_story_input_keeps_the_active_panel_and_usable_buttons(
    monkeypatch, handler, states, name, list_count,
):
    bot = Bot("123456:test-control-panel-token")
    state = FSMContext(MemoryStorage(), StorageKey(bot_id=123456, chat_id=7, user_id=7))
    await state.set_state(states.name)
    await state.set_data({"origin_chat_id": 7, "origin_message_id": 99})
    message = Message(
        message_id=123, date=utc_now(), chat=Chat(id=7, type="private"), text=name,
    ).as_(bot)
    edit = AsyncMock(return_value=message.model_copy(update={"message_id": 99}))
    send = AsyncMock()
    monkeypatch.setattr(Bot, "edit_message_text", edit)
    monkeypatch.setattr(Message, "answer", send)
    ready_lists = [
        SimpleNamespace(
            id=list_id, name=f"Ready {list_id}", member_count=10,
            premium_count=3, non_premium_count=7, username_count=9,
        )
        for list_id in range(1, list_count + 1)
    ]
    lists = SimpleNamespace(list_ready_subscriber_lists=AsyncMock(
        return_value=(ready_lists, list_count),
    ))
    try:
        await handler(message, state, lists)
        assert edit.call_args.kwargs["message_id"] == 99
        keyboard = edit.call_args.kwargs["reply_markup"].inline_keyboard
        assert keyboard
        assert (await state.get_data())["origin_message_id"] == 99
        if len(name) == 1:
            expected = states.name
        else:
            expected = states.segment if list_count == 1 else states.subscriber_list
            next_button = ":segment:all" if list_count == 1 else ":set_list:1"
            assert any(
                button.callback_data.endswith(next_button) for row in keyboard for button in row
            )
        assert await state.get_state() == expected.state
        send.assert_not_awaited()
    finally:
        await bot.session.close()
