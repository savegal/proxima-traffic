"""Chat catalog, folder import and order audience regressions."""

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.fsm.storage.memory import MemoryStorage
from telethon import types

from proxima_traffic.accounts import ChatFolderEntry, ChatFolderPreview
from proxima_traffic.bot import handlers
from proxima_traffic.bot.direct_message_ui import (
    direct_campaigns_menu,
    direct_messages_home_menu,
    subscriber_import_result_menu,
)
from proxima_traffic.bot.keyboards import (
    order_target_list_picker,
    target_details_menu,
    targets_menu,
)
from proxima_traffic.bot.repository import AdminRepository, Page, TargetListView, TargetSeed
from proxima_traffic.bot.states import OrderDraftState
from proxima_traffic.bot.target_navigation import preserve_target_navigation, target_list_return
from proxima_traffic.live_gateway import TelethonGateway
from proxima_traffic.models import Account, Target, TargetList
from proxima_traffic.services import ConflictError


def _state() -> FSMContext:
    return FSMContext(MemoryStorage(), StorageKey(bot_id=1, chat_id=2, user_id=3))


def _callbacks(markup) -> dict[str, str]:
    return {
        button.callback_data: button.text
        for row in markup.inline_keyboard for button in row if button.callback_data
    }


@pytest.fixture
def panels(monkeypatch):
    mocks = SimpleNamespace(
        edit=AsyncMock(), origin=AsyncMock(), answer=AsyncMock(), draft=AsyncMock(),
    )
    monkeypatch.setattr(handlers, "_edit_callback", mocks.edit)
    monkeypatch.setattr(handlers, "_edit_origin", mocks.origin)
    monkeypatch.setattr(handlers, "_safe_callback_answer", mocks.answer)
    monkeypatch.setattr(handlers, "_show_order_draft", mocks.draft)
    return mocks


async def test_chat_identity_normalizes_links_and_promotes_listed_chat(app):
    repository = AdminRepository(app.state.database.session_factory)
    catalog, added, skipped = await repository.create_target_list(
        name="  Робочі   чати  ",
        chat_refs=["@MY_Room", "https://t.me/my_room/42", "tg:resolve?domain=My_Room"],
    )
    assert (catalog.name, added, skipped) == ("Робочі чати", 1, 0)
    listed = (await repository.list_target_list_targets(catalog.id, 0, 7)).items[0]
    assert not listed.is_standalone
    assert await repository.import_targets(["https://MY_Room.t.me/42"]) == (1, 0)
    promoted = await repository.get_target(listed.id)
    assert promoted.is_standalone and not promoted.approved_by_operator
    with pytest.raises(ConflictError, match="уже добавлен"):
        await repository.create_target(chat_ref="https://t.me/MY_Room")
    async with app.state.database.session_factory() as session:
        session.add(Target(chat_ref="@Legacy_Room", title="Old public reference"))
        await session.commit()
    with pytest.raises(ConflictError, match="уже добавлен"):
        await repository.create_target(chat_ref="@legacy_room")
    assert await repository.import_targets(["@LEGACY_Room"]) == (0, 1)
    with pytest.raises(ConflictError):
        await repository.create_target(chat_ref="https://t.me/addlist/FolderToken")
    with pytest.raises(ConflictError):
        await repository.create_target_list(name=" " * 5, chat_refs=["@room"])


async def test_chat_search_uses_literal_unicode_names_links_and_peer_ids(app):
    repository = AdminRepository(app.state.database.session_factory)
    async with app.state.database.session_factory() as session:
        exact = Target(
            chat_ref="@my_room", title="СЛОБОЖАНСЬКА_100%", telegram_peer_id=-100123456,
        )
        other = Target(chat_ref="@myaroom", title="СлобожанськаX1000")
        session.add_all([exact, other])
        await session.commit()
    for query in ("https://t.me/My_Room/42", "слобожанська_", "100%", "-100123456"):
        assert [t.id for t in await repository.search_targets(query)] == [exact.id]
    assert len(await repository.search_targets("СЛОБОЖАНСЬКА")) == 2
    assert await repository.search_targets("9" * 120) == []
    catalog, _, _ = await repository.create_target_list(
        name="РОБОТА_100%", chat_refs=["@my_room"],
    )
    await repository.create_target_list(name="РоботаX1000", chat_refs=["@myaroom"])
    assert [v.id for v in await repository.search_target_lists("робота_100%")] == [catalog.id]
    assert [t.id for t in await repository.search_target_list_targets(
        catalog.id, "слобожанська_",
    )] == [exact.id]


async def test_chat_type_filters_and_bulk_actions_stay_within_their_scope(app):
    repository = AdminRepository(app.state.database.session_factory)
    async with app.state.database.session_factory() as session:
        group = Target(chat_ref="@group_room", title="Group", chat_type="supergroup")
        channel = Target(chat_ref="@channel_room", title="Channel", chat_type="channel")
        bad = Target(
            chat_ref="@bad_channel", title="Bad", chat_type="channel", quality_status="bad",
        )
        unknown = Target(chat_ref="@unknown_room", title="Unknown")
        hidden = Target(
            chat_ref="@listed_only", title="Listed only", chat_type="channel", is_standalone=False,
        )
        session.add_all([group, channel, bad, unknown, hidden])
        await session.commit()
    assert [t.id for t in (await repository.list_targets(999, 1, filter_name="groups")).items] == [
        group.id,
    ]
    assert (await repository.list_targets(999, 1, filter_name="groups")).page == 0
    assert (await repository.list_targets(0, 0, filter_name="channels")).page_size == 1
    assert (await repository.list_targets(0, 5000)).page_size == 500
    assert await repository.set_standalone_targets_approval(True, filter_name="channels") == (1, 1)
    assert [t.id for t in (await repository.list_targets(0, 7, filter_name="enabled")).items] == [
        channel.id,
    ]
    assert not (await repository.get_target(group.id)).approved_by_operator
    assert not (await repository.get_target(hidden.id)).approved_by_operator
    assert not (await repository.get_target(bad.id)).approved_by_operator
    assert await repository.set_standalone_targets_approval(False, filter_name="channels") == (1, 0)
    assert [t.id for t in (await repository.list_targets(0, 7, filter_name="unknown")).items] == [
        unknown.id,
    ]
    with pytest.raises(ConflictError):
        await repository.list_targets(0, 7, filter_name="wrong")


async def test_list_channel_filter_does_not_change_shared_chat_or_other_list(app):
    repository = AdminRepository(app.state.database.session_factory)
    entries = [
        TargetSeed("@own_channel", "Own channel", "channel"),
        TargetSeed("@work_group", "Work group", "supergroup"),
    ]
    first, _, _ = await repository.create_target_list(name="First", entries=entries)
    second, _, _ = await repository.create_target_list(name="Second", entries=entries)
    channels = await repository.list_target_list_targets(first.id, 999, 7, filter_name="channels")
    assert channels.page == 0 and len(channels.items) == 1
    assert channels.items[0].chat_ref == "@own_channel"
    groups = await repository.list_target_list_targets(first.id, 0, 7, filter_name="groups")
    assert [t.chat_ref for t in groups.items] == ["@work_group"]
    assert await repository.set_target_list_targets_approval(
        first.id, [channels.items[0].id], True,
    ) == (1, 0)
    assert (await repository.get_target_list_view(first.id)).approved_count == 1
    assert (await repository.get_target_list_view(second.id)).approved_count == 0
    assert not (await repository.get_target(channels.items[0].id)).approved_by_operator
    enabled = await repository.list_target_list_targets(first.id, 99, 7, filter_name="enabled")
    assert enabled.page == 0


async def test_enabled_list_is_not_hidden_behind_500_new_disabled_lists(app):
    repository = AdminRepository(app.state.database.session_factory)
    catalog, _, _ = await repository.create_target_list(name="Working", chat_refs=["@work_room"])
    await repository.set_target_list_approval(catalog.id, True)
    async with app.state.database.session_factory() as session:
        session.add_all(TargetList(name=f"Empty {number}") for number in range(501))
        await session.commit()
    assert [item.id for item in await repository.available_target_lists()] == [catalog.id]


async def test_list_search_reports_excluded_chats_instead_of_disabled_status(app):
    repository = AdminRepository(app.state.database.session_factory)
    catalog, _, _ = await repository.create_target_list(name="Excluded", chat_refs=["@bad_room"])
    target = (await repository.list_target_list_targets(catalog.id, 0, 7)).items[0]
    async with app.state.database.session_factory() as session:
        stored = await session.get(Target, target.id)
        stored.quality_status = "bad"
        await session.commit()
    item = (await repository.search_target_lists("Excluded"))[0]
    assert item.bad_count == 1 and item.disabled_count == 0


async def test_folder_import_includes_writable_channels_and_reports_read_only(monkeypatch, panels):
    entries = tuple(ChatFolderEntry(
        peer_id=-100100 - index, title=title, username=title, chat_type=kind,
        accessible=accessible, already_joined=True, can_send_hint=writable,
    ) for index, (title, kind, accessible, writable) in enumerate([
        ("OwnChannel", "channel", True, True),
        ("ReadOnly", "channel", True, False),
        ("Unavailable", "channel", False, False),
        ("Group", "supergroup", True, True),
    ]))
    preview = ChatFolderPreview("FolderToken", "Work", entries)
    finish = AsyncMock()
    monkeypatch.setattr(handlers, "_finish_target_import", finish)
    state = _state()
    await state.update_data(target_folder_slugs=["FolderToken"])
    service = SimpleNamespace(inspect_chat_folder=AsyncMock(return_value=preview))
    await handlers.import_target_folders(
        SimpleNamespace(data="target:folder:account:7"), state, object(), object(), service,
    )
    values = finish.call_args.kwargs
    assert {v.chat_ref for v in values["folder_entries"]} == {"@ownchannel", "@group"}
    assert values["folder_stats"]["channels"] == 1
    assert values["folder_stats"]["channels_skipped"] == 2
    assert values["folder_stats"]["groups"] == 1
    assert values["folder_stats"]["inaccessible"] == 1


async def test_order_search_marks_only_selected_chats_and_keeps_search_when_toggling(panels):
    state = _state()
    await state.update_data(
        order_draft_active=True, order_audience_search_kind="chats", order_selected_target_ids=[1],
    )
    targets = [SimpleNamespace(id=1, title="First"), SimpleNamespace(id=2, title="Second")]
    repository = SimpleNamespace(search_targets=AsyncMock(return_value=targets))
    await handlers.search_order_audience(SimpleNamespace(text="room"), state, object(), repository)
    markup = panels.origin.call_args.args[3]
    buttons = _callbacks(markup)
    assert buttons["order:audience:toggle:1"].startswith("✓")
    assert buttons["order:audience:toggle:2"].startswith("○")
    assert "order:audience:done" in buttons
    assert (await state.get_data())["order_audience_search_query"] == "room"
    await handlers.toggle_order_audience_target(
        SimpleNamespace(data="order:audience:toggle:1"), state, repository,
    )
    assert (await state.get_data())["order_selected_target_ids"] == []
    assert _callbacks(panels.edit.call_args.args[2])["order:audience:toggle:1"].startswith("○")
    assert "room" in panels.edit.call_args.args[1]


async def test_order_deselection_works_after_chat_has_been_deleted(monkeypatch):
    state = _state()
    await state.update_data(order_selected_target_ids=[99])
    redraw = AsyncMock()
    monkeypatch.setattr(handlers, "_show_order_target_checklist", redraw)
    repository = SimpleNamespace(get_target=AsyncMock(side_effect=AssertionError("deleted")))
    await handlers.toggle_order_audience_target(
        SimpleNamespace(data="order:audience:toggle:99"), state, repository,
    )
    assert (await state.get_data())["order_selected_target_ids"] == []
    repository.get_target.assert_not_awaited()


async def test_order_audience_changes_require_reconfirmation(monkeypatch, panels):
    state = _state()
    await state.set_state(OrderDraftState.audience_targets)
    await state.update_data(order_draft_active=True, order_selected_target_ids=[1, 2, 3])
    repository = SimpleNamespace(targets_by_ids=AsyncMock(return_value={
        1: SimpleNamespace(
            id=1, is_standalone=True, approved_by_operator=True, quality_status="good",
        ),
        2: SimpleNamespace(
            id=2, is_standalone=True, approved_by_operator=False, quality_status="good",
        ),
    }))
    redraw = AsyncMock()
    monkeypatch.setattr(handlers, "_show_order_target_checklist", redraw)
    callback = SimpleNamespace(data="order:audience:done", message=None)
    await handlers.finish_order_audience_targets(callback, state, repository)
    assert (await state.get_data())["order_selected_target_ids"] == [1]
    assert await state.get_state() == OrderDraftState.audience_targets.state
    panels.draft.assert_not_awaited()
    await handlers.finish_order_audience_targets(callback, state, repository)
    assert await state.get_state() == OrderDraftState.action.state
    panels.draft.assert_awaited_once()


@pytest.mark.parametrize("count,bad,reason", [(0, 0, "Список пуст"), (2, 2, "Все чаты")])
async def test_empty_and_excluded_order_lists_never_offer_pointless_activation(
    panels, count, bad, reason,
):
    repository = SimpleNamespace(get_target_list_view=AsyncMock(
        return_value=TargetListView(1, "Work", count, 0, bad),
    ))
    await handlers.choose_order_target_list(
        SimpleNamespace(data="order:audience:list:1"), _state(), repository,
    )
    assert reason in panels.edit.call_args.args[1]
    assert not any("activate" in key for key in _callbacks(panels.edit.call_args.args[2]))


def test_chat_filter_survives_card_actions_and_uses_scoped_bulk_buttons():
    target = Target(id=7, title="Channel", approved_by_operator=True, quality_status="good")
    page = Page([target], 2, 7, 22)
    markup = targets_menu(page, filter_name="channels")
    assert target_list_return(markup) == "target:list:channels:2"
    assert "targets:bulk:revoke:2:channels" in _callbacks(markup)
    card = preserve_target_navigation(target_details_menu(target, 2), target_list_return(markup))
    assert "target:list:channels:2" in _callbacks(card)
    assert "menu:targets:2" not in _callbacks(card)


def test_auto_delete_is_the_primary_action_on_entry_and_saved_tasks():
    for markup in (direct_messages_home_menu(), direct_campaigns_menu([], 0, 0, 7),
                   subscriber_import_result_menu(1)):
        assert markup.inline_keyboard[0][0].callback_data == "dm:service:new"


@pytest.mark.parametrize("source,scope", [
    ("targets:bulk:approve:4", "all"),
    ("targets:bulk:approve:4:channels", "channels"),
])
async def test_chat_bulk_callbacks_support_old_panels_and_filtered_panels(panels, source, scope):
    repository = SimpleNamespace(
        set_standalone_targets_approval=AsyncMock(return_value=(2, 0)),
        list_targets=AsyncMock(return_value=Page([], 0, 7, 0)),
    )
    await handlers.change_all_standalone_targets_approval(
        SimpleNamespace(data=source, message=None), repository,
    )
    repository.set_standalone_targets_approval.assert_awaited_once_with(True, filter_name=scope)
    repository.list_targets.assert_awaited_once_with(4, handlers.PAGE_SIZE, filter_name=scope)


async def test_import_size_limit_checks_downloaded_bytes_without_file_metadata(monkeypatch):
    answer = AsyncMock()
    finish = AsyncMock()
    monkeypatch.setattr(handlers, "answer_panel_input", answer)
    monkeypatch.setattr(handlers, "_finish_target_import", finish)

    async def download(document, *, destination):
        destination.write(b"a" * 1_048_577)

    message = SimpleNamespace(document=SimpleNamespace(file_name="rooms.txt", file_size=None))
    await handlers.import_target_document(
        message, _state(), SimpleNamespace(download=download), object(),
    )
    assert "1 МБ" in answer.call_args.args[2]
    finish.assert_not_awaited()


@pytest.mark.parametrize("kind,writable", [
    ("channel", True), ("channel", False), ("supergroup", True), ("group", True),
])
async def test_live_access_check_returns_actual_chat_type_without_joining(kind, writable):
    if kind == "group":
        entity = types.Chat(
            id=10, title="Work", photo=types.ChatPhotoEmpty(), participants_count=3,
            date=None, version=1,
        )
    else:
        entity = types.Channel(
            id=10, title="Work", photo=types.ChatPhotoEmpty(), date=None,
            megagroup=kind == "supergroup", broadcast=kind == "channel",
            admin_rights=types.ChatAdminRights(post_messages=True) if writable else None,
        )
    gateway = object.__new__(TelethonGateway)

    @asynccontextmanager
    async def account_operation(account_id):
        yield

    gateway._account_operation = account_operation
    gateway._ensure_client = AsyncMock(return_value=object())
    gateway._resolve_preflight_entity = AsyncMock(return_value=entity)
    gateway._respect_chat_slow_mode = AsyncMock(return_value=0)
    gateway._known_target_timing = AsyncMock(return_value=(0, None))
    gateway._entity_cache = {}
    gateway._joined = set()
    result = await gateway.inspect_target(account=Account(id=1), target=Target(id=2))
    assert result.telegram_chat_type == kind
    assert result.telegram_title == "Work"
    assert result.can_send is writable


def test_order_list_picker_distinguishes_empty_excluded_and_disabled_lists():
    items = [
        TargetListView(1, "Empty", 0, 0), TargetListView(2, "Bad", 2, 0, 2),
        TargetListView(3, "Disabled", 2, 0),
    ]
    buttons = _callbacks(order_target_list_picker(Page(items, 0, 7, 3)))
    assert "пустой список" in buttons["order:audience:list:1"]
    assert "все чаты исключены" in buttons["order:audience:list:2"]
    assert "нужно включить" in buttons["order:audience:list:3"]
