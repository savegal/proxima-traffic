from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import Chat, InlineKeyboardButton, InlineKeyboardMarkup, Message
from telethon.errors import UsernameNotModifiedError, UsernameOccupiedError

from proxima_traffic.accounts import AccountProfileError, normalize_profile_username
from proxima_traffic.bot import handlers
from proxima_traffic.bot.states import AccountNameEditState, AccountUsernameEditState
from proxima_traffic.models import Account, utc_now


@pytest.mark.parametrize("value", ["@", "ab", "12345", "name_", "имя123", "a" * 33, "a\nbcd"])
def test_invalid_username_cannot_reach_telegram(value):
    with pytest.raises(AccountProfileError):
        normalize_profile_username(value)


@pytest.mark.parametrize(
    "value,normalized", [("@Valid_name", "Valid_name"), ("Name_7", "Name_7"), ("", "")]
)
def test_username_normalization(value, normalized):
    assert normalize_profile_username(value) == normalized


@pytest.mark.parametrize("username", ["@New_name", ""])
@pytest.mark.parametrize("idempotent", [False, True])
async def test_username_change_and_removal_are_confirmed_and_saved(
    app, monkeypatch, username, idempotent
):
    service = app.state.account_service
    async with app.state.database.session_factory() as session:
        account = Account(label="Username", ownership_confirmed=True, username="old_name")
        session.add(account)
        await session.commit()
    writes = []

    async def operation(account_id, apply, **kwargs):
        assert kwargs["expected_session_fingerprint"]

        class Client:
            async def __call__(self, request):
                writes.append(request.username)
                if idempotent:
                    raise UsernameNotModifiedError(request=request)

        await apply(Client())
        return SimpleNamespace(username=username.lstrip("@") or None, photo=None), None

    monkeypatch.setattr(service, "_run_profile_operation", operation)
    await service.update_profile_username(account.id, username=username)
    assert writes == [username.lstrip("@")]
    assert (await service.get_account(account.id)).username == (username.lstrip("@") or None)


async def test_wrong_username_readback_is_saved_as_actual_and_reported_as_unconfirmed(
    app, monkeypatch
):
    service = app.state.account_service
    async with app.state.database.session_factory() as session:
        account = Account(label="Unconfirmed", username="old_name")
        session.add(account)
        await session.commit()
    monkeypatch.setattr(
        service,
        "_run_profile_operation",
        AsyncMock(
            return_value=(
                SimpleNamespace(username="actual_name", photo=None),
                None,
            )
        ),
    )
    with pytest.raises(AccountProfileError, match="не подтвердил"):
        await service.update_profile_username(account.id, username="requested")
    assert (await service.get_account(account.id)).username == "actual_name"


async def test_occupied_username_has_a_readable_error_without_changing_the_card(app):
    service = app.state.account_service
    async with app.state.database.session_factory() as session:
        account = Account(label="Occupied", username="old_name")
        session.add(account)
        await session.commit()

    class Client:
        async def __call__(self, request):
            raise UsernameOccupiedError(request=request)

    class Coordinator:
        async def run_account_operation(self, account_id, apply):
            await apply(Client())

    service.bind_client_coordinator(Coordinator())
    with pytest.raises(AccountProfileError, match="уже занят"):
        await service.update_profile_username(account.id, username="occupied")
    assert (await service.get_account(account.id)).username == "old_name"


async def test_username_removal_confirmation_is_consumed_once(monkeypatch):
    state = FSMContext(MemoryStorage(), StorageKey(bot_id=1, chat_id=2, user_id=2))
    await state.set_state(AccountUsernameEditState.confirm)
    await state.update_data(profile_account_id=7, profile_page=3, profile_username="")
    service = SimpleNamespace(update_profile_username=AsyncMock())
    monkeypatch.setattr(handlers, "_safe_callback_answer", AsyncMock())
    details = AsyncMock()
    monkeypatch.setattr(handlers, "_show_account_details", details)
    callback = SimpleNamespace(data="account:username:confirm:7:3", message=None)
    await handlers.confirm_account_username_edit(callback, state, service, None)
    await handlers.confirm_account_username_edit(callback, state, service, None)
    service.update_profile_username.assert_awaited_once_with(7, username="")
    assert "удалён" in details.call_args.kwargs["banner"]
    assert await state.get_state() is None


async def test_username_old_confirmation_does_not_consume_a_new_wizard(monkeypatch):
    state = FSMContext(MemoryStorage(), StorageKey(bot_id=1, chat_id=2, user_id=2))
    await state.set_state(AccountNameEditState.first_name)
    await state.update_data(profile_account_id=7, profile_first_name="Draft")
    service = SimpleNamespace(update_profile_username=AsyncMock())
    monkeypatch.setattr(handlers, "_safe_callback_answer", AsyncMock())
    await handlers.confirm_account_username_edit(
        SimpleNamespace(data="account:username:confirm:7:3"),
        state,
        service,
        None,
    )
    service.update_profile_username.assert_not_awaited()
    assert (await state.get_data())["profile_first_name"] == "Draft"


async def test_attachment_cannot_clear_a_username(monkeypatch):
    state = FSMContext(MemoryStorage(), StorageKey(bot_id=1, chat_id=2, user_id=2))
    await state.set_state(AccountUsernameEditState.text)
    error = AsyncMock()
    monkeypatch.setattr(handlers, "answer_panel_input", error)
    await handlers.account_profile_username(SimpleNamespace(text=None), state, None)
    error.assert_awaited_once()
    assert await state.get_state() == AccountUsernameEditState.text.state


@pytest.mark.parametrize("text", ["@New_name", "-"])
async def test_username_preview_keeps_account_selection_and_list_scope(text):
    state = FSMContext(MemoryStorage(), StorageKey(bot_id=1, chat_id=2, user_id=2))
    callback = SimpleNamespace(
        message=Message.model_construct(
            message_id=10,
            date=utc_now(),
            chat=Chat(id=2, type="private"),
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[
                    [
                        InlineKeyboardButton(text="List", callback_data="account:browse:p:8:3"),
                    ]
                ]
            ),
        )
    )
    await handlers._remember_origin(callback, state)
    await state.set_state(AccountUsernameEditState.text)
    await state.update_data(profile_account_id=7, profile_page=3)
    bot = SimpleNamespace(edit_message_text=AsyncMock())
    await handlers.account_profile_username(SimpleNamespace(text=text), state, bot)
    request = bot.edit_message_text.call_args.kwargs
    callbacks = {
        button.callback_data for row in request["reply_markup"].inline_keyboard for button in row
    }
    assert "account:username:confirm:7:3" in callbacks
    assert "account:browse:p:8:3" in callbacks
    assert (await state.get_data())["profile_username"] == (text.lstrip("@") if text != "-" else "")
