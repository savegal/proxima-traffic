"""Account screen regressions: confirmed writes, recoverable forms and list scope."""

import json
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import CallbackQuery, Chat, InlineKeyboardButton, InlineKeyboardMarkup, Message

from proxima_traffic.accounts import AccountProfileError
from proxima_traffic.bot import handlers
from proxima_traffic.bot.account_navigation import account_list_return, preserve_account_navigation
from proxima_traffic.bot.keyboards import account_details_menu, accounts_menu
from proxima_traffic.bot.renderers import account_details_text, accounts_text
from proxima_traffic.bot.repository import AccountListFilter, Page
from proxima_traffic.bot.states import (
    AccountAboutBulkState,
    AccountAboutEditState,
    AccountNameEditState,
)
from proxima_traffic.models import Account, AccountSessionSource, AccountStatus, utc_now
from proxima_traffic.services import NotFoundError


def _state():
    return FSMContext(MemoryStorage(), StorageKey(bot_id=1, chat_id=2, user_id=2))


def _callbacks(markup):
    return {button.callback_data for row in markup.inline_keyboard for button in row}


@pytest.mark.parametrize("text", ["", " ", "\n\t"])
def test_empty_bio_input_cannot_clear_a_profile(text):
    with pytest.raises(ValueError, match="Для очистки"):
        handlers._profile_about_input(text)
    assert handlers._profile_about_input("-") == ""


def test_screenshot_bio_preview_uses_the_text_sent_to_telegram():
    text = "Нова Слобожанська группа\r\nhttps://t.me/+x8K1UDr6yVM1ZDhi"
    assert handlers._profile_about_input(text) == text.replace("\r\n", " ")
    with pytest.raises(ValueError, match="управляющие"):
        handlers._profile_about_input("Bio\x00hidden")


@pytest.mark.parametrize("observations", [["Old", "Group https://t.me/example"], ["Different"] * 3])
async def test_bio_readback_retries_reads_only_and_saves_observed_profile(
    app, monkeypatch, observations,
):
    service = app.state.account_service
    async with app.state.database.session_factory() as session:
        account = Account(label="bio", ownership_confirmed=True, about="Old")
        session.add(account)
        await session.commit()
    writes, reads = [], []

    class Client:
        async def __call__(self, request):
            if type(request).__name__ == "UpdateProfileRequest":
                writes.append(request.about)
                return SimpleNamespace()
            reads.append(type(request).__name__)
            return SimpleNamespace(full_user=SimpleNamespace(about=observations[len(reads) - 1]))

    async def operation(account_id, apply, **kwargs):
        return SimpleNamespace(first_name="Name", photo=None), await apply(Client())

    monkeypatch.setattr(service, "_run_profile_operation", operation)
    if observations[-1] == "Different":
        with pytest.raises(AccountProfileError, match="не подтвердил"):
            await service.update_profile_about(account.id, about="Group\nhttps://t.me/example")
    else:
        await service.update_profile_about(account.id, about="Group\nhttps://t.me/example")
    assert writes == ["Group https://t.me/example"]
    assert len(reads) == len(observations)
    assert (await service.get_account(account.id)).about == observations[-1]


@pytest.mark.parametrize("failure", [False, True])
async def test_bio_confirmation_is_consumed_once_and_finishes_on_a_working_card(
    monkeypatch, failure,
):
    state = _state()
    await state.set_state(AccountAboutEditState.confirm)
    await state.update_data(profile_account_id=7, profile_page=3, profile_about="")
    service = SimpleNamespace(update_profile_about=AsyncMock(
        side_effect=AccountProfileError("Readback failed") if failure else None,
    ))
    callback = SimpleNamespace(data="account:about:confirm:7:3", message=None)
    details, ack = AsyncMock(), AsyncMock()
    monkeypatch.setattr(handlers, "_show_account_details", details)
    monkeypatch.setattr(handlers, "_safe_callback_answer", ack)
    await handlers.confirm_account_about_edit(callback, state, service, None)
    assert await state.get_state() is None
    assert await state.get_data() == {}
    service.update_profile_about.assert_awaited_once_with(7, about="")
    details.assert_awaited_once()
    assert ("не подтверждено" if failure else "обновлено") in details.call_args.kwargs["banner"]
    await handlers.confirm_account_about_edit(callback, state, service, None)
    assert service.update_profile_about.await_count == 1


async def test_old_bio_confirmation_cannot_consume_a_new_name_draft(monkeypatch):
    state = _state()
    await state.set_state(AccountNameEditState.first_name)
    await state.update_data(profile_account_id=7, profile_first_name="New draft")
    service = SimpleNamespace(update_profile_about=AsyncMock())
    monkeypatch.setattr(handlers, "_safe_callback_answer", AsyncMock())
    await handlers.confirm_account_about_edit(
        SimpleNamespace(data="account:about:confirm:7:3"), state, service, None,
    )
    service.update_profile_about.assert_not_awaited()
    assert await state.get_state() == AccountNameEditState.first_name.state
    assert (await state.get_data())["profile_first_name"] == "New draft"


async def test_non_text_last_name_cannot_clear_the_name(monkeypatch):
    state = _state()
    await state.set_state(AccountNameEditState.last_name)
    await state.update_data(profile_account_id=7, profile_first_name="Name")
    error, preview = AsyncMock(), AsyncMock()
    monkeypatch.setattr(handlers, "answer_panel_input", error)
    monkeypatch.setattr(handlers, "_edit_origin", preview)
    await handlers.account_profile_last_name(SimpleNamespace(text=None), state, None)
    error.assert_awaited_once()
    preview.assert_not_awaited()
    assert await state.get_state() == AccountNameEditState.last_name.state


def test_list_scope_uses_current_page_instead_of_previous_pagination_arrow():
    menu = accounts_menu(
        Page([], page=3, page_size=7, total=40),
        account_filter=AccountListFilter.PREMIUM, group_id=8,
    )
    assert account_list_return(menu) == "account:browse:p:8:3"


async def test_scope_survives_callback_wizard_preview_and_return(monkeypatch):
    return_to = "account:browse:p:8:3"
    markup = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="Back", callback_data=return_to),
    ]])
    message = Message.model_construct(
        message_id=10, date=utc_now(), chat=Chat(id=2, type="private"), reply_markup=markup,
    )
    callback = SimpleNamespace(data="account:about:edit:7:3", message=message)
    state = _state()
    await handlers._remember_origin(callback, state)
    await state.set_state(AccountAboutEditState.text)
    await state.update_data(profile_account_id=7, profile_page=3)
    bot = SimpleNamespace(edit_message_text=AsyncMock())
    await handlers.account_profile_about(SimpleNamespace(text="Line one\nLine two"), state, bot)
    sent = bot.edit_message_text.call_args.kwargs
    assert "Line one Line two" in sent["text"]
    assert return_to in _callbacks(sent["reply_markup"])
    assert "account:about:confirm:7:3" in _callbacks(sent["reply_markup"])
    back = preserve_account_navigation(InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="Account", callback_data="account:details:7:3"),
    ]]), return_to)
    assert "account:view:7:p:8:3" in _callbacks(back)


async def test_callback_renderer_keeps_scoped_return_in_the_telegram_request(monkeypatch):
    requests = []

    class Bot:
        async def __call__(self, request, **kwargs):
            requests.append(request)
            return True

    markup = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="List", callback_data="account:browse:p:8:3"),
    ]])
    message = Message.model_construct(
        message_id=10, date=utc_now(), chat=Chat(id=2, type="private"), reply_markup=markup,
    ).as_(Bot())
    callback = SimpleNamespace(data="account:about:edit:7:3", message=message)
    monkeypatch.setattr(handlers, "callback_is_current", lambda callback: True)
    monkeypatch.setattr(handlers, "_safe_callback_answer", AsyncMock())
    await handlers._edit_callback(callback, "Edit bio", InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="Cancel", callback_data="fsm:cancel"),
    ]]))
    assert len(requests) == 1
    assert _callbacks(requests[0].reply_markup) == {"fsm:cancel", "account:browse:p:8:3"}


async def test_browsing_away_abandons_the_wizard(monkeypatch):
    state = _state()
    await state.set_state(AccountAboutEditState.text)
    await state.update_data(profile_account_id=7)
    show = AsyncMock()
    monkeypatch.setattr(handlers, "_show_accounts", show)
    await handlers.browse_accounts(
        SimpleNamespace(data="account:browse:p:8:3"), None, state,
    )
    assert await state.get_state() is None
    assert await state.get_data() == {}
    assert show.call_args.kwargs == {"account_filter": AccountListFilter.PREMIUM, "group_id": 8}


def test_cooldown_and_identity_mismatch_do_not_look_ready():
    account = Account(
        id=7, label="Paused", ownership_confirmed=True, status=AccountStatus.ACTIVE,
        session_source=AccountSessionSource.TDATA, authorized=True,
        cooldown_until=utc_now() + timedelta(hours=2), cooldown_reason="flood_wait",
    )
    text = account_details_text(account, proxy_slot=None)
    assert "Защитная пауза Telegram до" in text
    assert "Аккаунт готов:" not in text
    account.status = AccountStatus.PAUSED
    account.cooldown_reason = "account_identity_mismatch"
    account.cooldown_until = None
    assert "account:toggle:7:0" not in _callbacks(account_details_menu(account, 0, has_proxy=False))
    assert "другой Telegram-аккаунт" in account_details_text(account, proxy_slot=None)


def test_main_card_omits_verbose_spambot_payload_and_diagnostics_keeps_it():
    account = Account(
        id=7, label="Limited", status=AccountStatus.PAUSED,
        session_source=AccountSessionSource.TDATA, spambot_checked_at=utc_now(),
        spambot_status="active_restriction", last_error="Proxy unavailable",
        spambot_response_json=json.dumps({"text": "Long raw SpamBot response"}),
    )
    compact = account_details_text(account, proxy_slot=None)
    diagnostics = account_details_text(account, proxy_slot=None, include_diagnostics=True)
    assert "Long raw SpamBot response" not in compact
    assert "Long raw SpamBot response" in diagnostics
    assert "Proxy unavailable" in compact and "Proxy unavailable" in diagnostics
    assert "Источник сессии" not in diagnostics


def test_empty_filtered_list_explains_filters_instead_of_recommending_import():
    text = accounts_text(Page([], 0, 7, 0), filter_label="На паузе", group_id=8)
    assert "Совпадений нет" in text
    assert "Выберите другой фильтр" in text


async def test_bulk_clear_requires_its_own_confirmation_and_reports_skipped_accounts(monkeypatch):
    state = _state()
    await state.update_data(profile_about_scope_ids=[1, 2], profile_about_scope_label="Group")
    service = SimpleNamespace(bulk_update_profile_about=AsyncMock(
        return_value=SimpleNamespace(updated=(Account(id=1),), failures=()),
    ))
    monkeypatch.setattr(
        handlers, "_ready_profile_accounts", AsyncMock(return_value=[Account(id=1)]),
    )
    monkeypatch.setattr(handlers, "_safe_callback_answer", AsyncMock())
    edit = AsyncMock()
    monkeypatch.setattr(handlers, "_edit_callback", edit)
    callback = SimpleNamespace(data="account:about:bulk:clear:confirm", message=None)
    await handlers.confirm_clear_bulk_account_about(callback, state, None, service)
    service.bulk_update_profile_about.assert_not_awaited()
    assert (await state.get_data())["profile_about_scope_ids"] == [1, 2]
    await handlers.ask_clear_bulk_account_about(callback, state)
    assert await state.get_state() == AccountAboutBulkState.clear_confirm.state
    await handlers.confirm_clear_bulk_account_about(callback, state, None, service)
    service.bulk_update_profile_about.assert_awaited_once_with([1], about="")
    assert "Выбрано: <b>2</b>" in edit.call_args.args[1]
    assert "Пропущено: <b>1</b>" in edit.call_args.args[1]
    await handlers.confirm_clear_bulk_account_about(callback, state, None, service)
    assert service.bulk_update_profile_about.await_count == 1


@pytest.mark.parametrize("diagnostics", [False, True])
async def test_card_refresh_keeps_list_and_membership_scope(monkeypatch, diagnostics):
    account = Account(id=7, label="Selected", status=AccountStatus.ACTIVE)
    service = SimpleNamespace(get_account=AsyncMock(return_value=account))
    markup = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="List", callback_data="account:browse:p:8:3"),
    ]])
    callback = SimpleNamespace(message=SimpleNamespace(reply_markup=markup))
    monkeypatch.setattr(handlers, "_account_proxy_summary", AsyncMock(return_value=(None, 0, None)))
    edit = AsyncMock()
    monkeypatch.setattr(handlers, "_edit_callback", edit)
    await handlers._show_account_details(
        callback, service, None, 7, 3, include_diagnostics=diagnostics,
    )
    callbacks = _callbacks(edit.call_args.args[2])
    assert "account:browse:p:8:3" in callbacks
    assert ("account:view:7:p:8:3" if diagnostics else "account:membership:7:p:8:3") in callbacks


async def test_deleted_group_has_an_escape_to_an_existing_list(monkeypatch):
    repository = SimpleNamespace(get_account_group=AsyncMock(side_effect=NotFoundError("gone")))
    edit = AsyncMock()
    monkeypatch.setattr(handlers, "_edit_callback", edit)
    await handlers._show_accounts(None, repository, 3, group_id=8)
    assert _callbacks(edit.call_args.args[2]) == {"account:browse:a:all:0"}


@pytest.mark.parametrize("data,handler_name", [
    ("account:tools:3", "show_account_tools"),
    ("account:manage:7:3", "show_account_access"),
    ("account:diagnostics:7:3", "show_account_diagnostics"),
    ("account:view:7:p:8:3", "account_scoped_details"),
    ("account:about:bulk:clear:confirm", "confirm_clear_bulk_account_about"),
])
async def test_new_screen_buttons_resolve_to_their_handler(data, handler_name):
    callback = CallbackQuery.model_construct(data=data)
    for handler in handlers.router.callback_query.handlers:
        accepted, _ = await handler.check(
            callback, raw_state=AccountAboutBulkState.clear_confirm.state,
        )
        if accepted:
            assert handler.callback.__name__ == handler_name
            return
    pytest.fail(f"No handler for {data}")
