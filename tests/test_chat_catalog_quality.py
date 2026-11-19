"""Composition, export, navigation and direct order creation from chat lists."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import Chat, Message
from sqlalchemy import func, select

from proxima_traffic.bot import handlers
from proxima_traffic.bot.keyboards import target_list_details_menu
from proxima_traffic.bot.renderers import target_list_details_text, targets_text
from proxima_traffic.bot.repository import AdminRepository, Page, TargetListView, TargetSeed
from proxima_traffic.bot.states import OrderDraftState, TargetImportState
from proxima_traffic.config import Settings
from proxima_traffic.models import Target, TargetListItem, utc_now
from proxima_traffic.services import ConflictError, NotFoundError
from proxima_traffic.target_import import parse_target_batch


def _state():
    return FSMContext(MemoryStorage(), StorageKey(bot_id=1, chat_id=2, user_id=3))


def _buttons(markup):
    return {
        b.callback_data: b.text for row in markup.inline_keyboard for b in row if b.callback_data
    }


@pytest.fixture
def panels(monkeypatch):
    mocks = SimpleNamespace(
        edit=AsyncMock(),
        origin=AsyncMock(),
        answer=AsyncMock(),
        input=AsyncMock(),
        draft=AsyncMock(),
    )
    for name, value in {
        "_edit_callback": mocks.edit,
        "_edit_origin_data": mocks.origin,
        "_safe_callback_answer": mocks.answer,
        "answer_panel_input": mocks.input,
        "_show_order_draft": mocks.draft,
    }.items():
        monkeypatch.setattr(handlers, name, value)
    return mocks


async def test_append_preserves_existing_memberships_and_other_lists(app):
    repo = AdminRepository(app.state.database.session_factory)
    first, _, _ = await repo.create_target_list(name="First", chat_refs=["@existing_room"])
    second, _, _ = await repo.create_target_list(name="Second", chat_refs=["@shared_room"])
    await repo.set_target_list_approval(first.id, True)
    await repo.set_target_list_approval(second.id, True)
    standalone = await repo.create_target(chat_ref="@shared_room")
    await repo.set_target_approval(standalone.id, True)

    _, added, skipped = await repo.append_target_list(
        first.id,
        chat_refs=["https://t.me/Existing_Room/42", "@shared_room", "@SHARED_room"],
        entries=[TargetSeed("@new_channel", "News", "channel", "FolderToken", -100123)],
    )
    assert (added, skipped) == (2, 1)
    members = {t.chat_ref: t for t in (await repo.list_target_list_targets(first.id, 0, 10)).items}
    assert members["@existing_room"].approved_by_operator
    assert not members["@shared_room"].approved_by_operator
    assert not members["@new_channel"].approved_by_operator
    assert members["@new_channel"].chat_type == "channel"
    assert members["@new_channel"].folder_slug == "FolderToken"
    assert (await repo.get_target(standalone.id)).approved_by_operator
    assert (await repo.get_target_list_view(second.id)).approved_count == 1
    assert (await repo.append_target_list(first.id, chat_refs=["@shared_room"]))[1:] == (0, 1)


async def test_append_is_atomic_and_concurrent_imports_do_not_duplicate_members(app):
    repo = AdminRepository(app.state.database.session_factory)
    catalog, _, _ = await repo.create_target_list(name="Work", chat_refs=["@seed_room"])
    results = await asyncio.gather(
        repo.append_target_list(catalog.id, chat_refs=["@first_room", "@shared_room"]),
        repo.append_target_list(catalog.id, chat_refs=["@shared_room", "@last_room"]),
    )
    assert sum(result[1] for result in results) == 3
    assert (await repo.get_target_list_view(catalog.id)).item_count == 4
    with pytest.raises(ConflictError):
        await repo.append_target_list(catalog.id, chat_refs=["@never_added", "invalid URL"])
    assert await repo.search_target_list_targets(catalog.id, "never_added") == []
    with pytest.raises(NotFoundError):
        await repo.append_target_list(99999, chat_refs=["@never_added"])
    async with app.state.database.session_factory() as session:
        assert await session.scalar(select(func.count()).select_from(TargetListItem)) == 4


async def test_export_is_complete_round_trippable_and_respects_list_permissions(app):
    repo = AdminRepository(app.state.database.session_factory)
    refs = [f"@room_{number:04}" for number in range(505)]
    refs += ["https://t.me/+AbCdEf123", "https://t.me/+abcdef123", "-100123456"]
    catalog, _, _ = await repo.create_target_list(name="Export", chat_refs=refs)
    name, exported = await repo.export_target_list(catalog.id)
    assert name == "Export" and len(exported) == len(refs)
    assert parse_target_batch(exported).canonical_targets == refs
    assert (await repo.export_target_list(catalog.id, enabled_only=True))[1] == []
    target = (await repo.list_target_list_targets(catalog.id, 0, 10)).items[0]
    await repo.set_target_list_target_approval(catalog.id, target.id, True)
    assert (await repo.export_target_list(catalog.id, enabled_only=True))[1] == [target.chat_ref]
    async with app.state.database.session_factory() as session:
        stored = await session.get(Target, target.id)
        stored.quality_status = "bad"
        await session.commit()
    assert (await repo.export_target_list(catalog.id, enabled_only=True))[1] == []


async def test_bulk_list_filter_changes_only_matching_members(app):
    repo = AdminRepository(app.state.database.session_factory)
    entries = [
        TargetSeed("@group_room", "Group", "supergroup"),
        TargetSeed("@news_room", "News", "channel"),
    ]
    catalog, _, _ = await repo.create_target_list(name="Work", entries=entries)
    other, _, _ = await repo.create_target_list(name="Other", entries=entries)
    assert await repo.set_target_list_approval(catalog.id, True, filter_name="channels") == 1
    assert [
        t.chat_ref
        for t in (
            await repo.list_target_list_targets(
                catalog.id,
                0,
                10,
                filter_name="enabled",
            )
        ).items
    ] == ["@news_room"]
    assert (await repo.get_target_list_view(other.id)).approved_count == 0
    assert await repo.set_target_list_approval(catalog.id, True, filter_name="disabled") == 1
    assert await repo.set_target_list_approval(catalog.id, False, filter_name="groups") == 1
    assert (await repo.get_target_list_view(catalog.id)).approved_count == 1
    with pytest.raises(ConflictError):
        await repo.set_target_list_approval(catalog.id, True, filter_name="unknown")


async def test_append_message_import_returns_to_same_list_without_creating_another(app, panels):
    repo = AdminRepository(app.state.database.session_factory)
    catalog, _, _ = await repo.create_target_list(name="Work", chat_refs=["@old_room"])
    await repo.set_target_list_approval(catalog.id, True)
    state = _state()
    await handlers.begin_target_list_append(
        SimpleNamespace(data=f"targetlist:append:{catalog.id}:3", message=None),
        state,
        repo,
    )
    assert await state.get_state() == TargetImportState.document.state
    await handlers.import_target_document(
        SimpleNamespace(document=None, text="https://t.me/old_room\n@new_room"),
        state,
        object(),
        repo,
    )
    view = await repo.get_target_list_view(catalog.id)
    assert (view.item_count, view.approved_count) == (2, 1)
    assert (await repo.list_target_lists(0, 7)).total == 1
    assert await state.get_state() is None
    assert "targetlist:details" not in _buttons(panels.origin.call_args.args[3])
    assert "menu:targetlists:3" in _buttons(panels.origin.call_args.args[3])
    assert "Добавлено в список: <b>1</b>" in panels.origin.call_args.args[2]


async def test_deleted_list_during_append_returns_validation_error(app, panels):
    repo = AdminRepository(app.state.database.session_factory)
    state = _state()
    await state.update_data(target_append_list_id=99999)
    await state.set_state(TargetImportState.document)
    await handlers.import_target_document(
        SimpleNamespace(document=None, text="@work_room"),
        state,
        object(),
        repo,
    )
    panels.input.assert_awaited_once()
    assert (await repo.list_target_lists(0, 7)).total == 0


async def test_new_list_import_opens_its_card_with_the_next_action(app, panels):
    repo = AdminRepository(app.state.database.session_factory)
    state = _state()
    await state.update_data(target_list_name="New work")
    await handlers.import_target_document(
        SimpleNamespace(document=None, text="@work_room"), state, object(), repo,
    )
    item = (await repo.list_target_lists(0, 7)).items[0]
    buttons = _buttons(panels.origin.call_args.args[3])
    assert f"targetlist:approve:{item.id}:0" in buttons
    assert f"targetlist:append:{item.id}:0" in buttons
    assert "Чаты пока выключены" in panels.origin.call_args.args[2]
    assert await state.get_state() is None


async def test_add_individual_chat_opens_its_card_and_keeps_catalog_page(app, panels):
    repo = AdminRepository(app.state.database.session_factory)
    state = _state()
    await state.update_data(target_list_return="target:list:channels:4")
    await handlers.target_chat_ref(
        SimpleNamespace(text="https://t.me/New_Room"), state, object(), repo,
    )
    target = await repo.find_target_by_chat_ref("@NEW_ROOM")
    assert target is not None and not target.approved_by_operator
    buttons = _buttons(panels.origin.call_args.args[3])
    assert f"target:approve:{target.id}:4" in buttons
    assert "пока выключен" in panels.origin.call_args.args[2]
    assert await state.get_state() is None


@pytest.mark.parametrize("action", ["append", "rename"])
async def test_cancel_chat_list_form_returns_to_its_card(app, panels, action):
    repo = AdminRepository(app.state.database.session_factory)
    catalog, _, _ = await repo.create_target_list(name="Work", chat_refs=["@work_room"])
    state = _state()
    callback = SimpleNamespace(data=f"targetlist:{action}:{catalog.id}:4", message=None)
    handler = (
        handlers.begin_target_list_append
        if action == "append"
        else handlers.begin_target_list_rename
    )
    await handler(callback, state, repo)
    await handlers.cancel_fsm(
        SimpleNamespace(data="fsm:cancel", message=None),
        state,
        repo,
        object(),
        object(),
    )
    assert "menu:targetlists:4" in _buttons(panels.edit.call_args.args[2])
    assert "Work" in panels.edit.call_args.args[1]
    assert await state.get_state() is None


@pytest.mark.parametrize(
    "source,filter_name,chat_page",
    [
        ("tls:5:2:channels:12", "channels", 12),
        ("tls:5:2", "all", 0),
    ],
)
async def test_list_search_keeps_page_and_filter_and_accepts_old_panels(
    panels,
    source,
    filter_name,
    chat_page,
):
    state = _state()
    repo = SimpleNamespace(
        get_target_list_view=AsyncMock(return_value=TargetListView(5, "Work", 2, 1)),
        search_target_list_targets=AsyncMock(
            return_value=[
                Target(
                    id=7,
                    chat_ref="@work_room",
                    title="Work",
                    approved_by_operator=True,
                )
            ]
        ),
    )
    await handlers.begin_target_list_chat_search(
        SimpleNamespace(data=source, message=None), state, repo
    )
    assert f"tlf:5:2:{filter_name}:{chat_page}" in _buttons(panels.edit.call_args.args[2])
    await handlers.perform_list_search(SimpleNamespace(text="work"), state, object(), repo)
    buttons = _buttons(panels.origin.call_args.args[3])
    assert f"tld:7:5:2:{chat_page}:{filter_name}" in buttons
    assert f"tlf:5:2:{filter_name}:{chat_page}" in buttons


async def test_order_from_list_selects_audience_without_creating_or_launching_campaign(panels):
    repo = SimpleNamespace(
        get_target_list_view=AsyncMock(return_value=TargetListView(5, "Work", 3, 2)),
        active_owned_accounts=AsyncMock(return_value=[SimpleNamespace(id=1)]),
        create_campaign=AsyncMock(),
    )
    state = _state()
    await handlers.start_order_from_target_list(
        SimpleNamespace(data="targetlist:order:5:2", message=None),
        state,
        repo,
        Settings(dry_run=True),
    )
    data = await state.get_data()
    assert data["target_list_id"] == 5 and data["target_id"] is None
    assert data["order_draft_active"] and data["order_mode"] == "broadcast"
    assert await state.get_state() == OrderDraftState.action.state
    repo.create_campaign.assert_not_awaited()
    panels.draft.assert_awaited_once()


async def test_order_from_disabled_list_keeps_existing_draft(panels):
    repo = SimpleNamespace(
        get_target_list_view=AsyncMock(return_value=TargetListView(5, "Work", 2, 0))
    )
    state = _state()
    await state.update_data(order_name="Keep this draft")
    await handlers.start_order_from_target_list(
        SimpleNamespace(data="targetlist:order:5:2", message=None),
        state,
        repo,
        Settings(dry_run=True),
    )
    assert (await state.get_data())["order_name"] == "Keep this draft"
    panels.draft.assert_not_awaited()


async def test_export_button_sends_utf8_txt_and_preserves_private_invite_case(monkeypatch, panels):
    send = AsyncMock()
    monkeypatch.setattr(Message, "answer_document", send)
    message = Message(message_id=1, date=utc_now(), chat=Chat(id=2, type="private"))
    repo = SimpleNamespace(
        export_target_list=AsyncMock(
            return_value=(
                "Work <list>",
                ["@work_room", "https://t.me/+AbCdEf123"],
            )
        )
    )
    await handlers.export_target_list_document(
        SimpleNamespace(data="targetlist:export:5:2", message=message),
        repo,
    )
    file = send.call_args.args[0]
    assert file.filename == "chat-list-5.txt"
    assert file.data.decode("utf-8").splitlines() == ["@work_room", "https://t.me/+AbCdEf123"]
    assert "&lt;list&gt;" in send.call_args.kwargs["caption"]


def test_list_cards_only_offer_actions_that_can_be_used():
    empty = TargetListView(1, "Empty", 0, 0)
    bad = TargetListView(2, "Excluded", 2, 0, 2)
    enabled = TargetListView(3, "Work", 2, 1)
    for item in (empty, bad):
        assert not any(
            key.startswith("targetlist:order:")
            for key in _buttons(
                target_list_details_menu(item, 0),
            )
        )
    assert not any(
        key.startswith("targetlist:export:")
        for key in _buttons(
            target_list_details_menu(empty, 0),
        )
    )
    assert "Добавить чаты" in target_list_details_text(empty)
    assert "Все чаты исключены" in target_list_details_text(bad)
    assert "Создать заказ" in target_list_details_text(enabled)
    assert "targetlist:order:3:0" in _buttons(target_list_details_menu(enabled, 0))


def test_chat_status_keeps_operator_choice_separate_from_error():
    target = Target(
        id=1,
        title="Work",
        chat_ref="@work_room",
        quality_status="working",
        approved_by_operator=True,
        last_error_code="target_write_forbidden",
    )
    assert "включён · есть ошибка" in targets_text(Page([target], 0, 7, 1))
    target.approved_by_operator = False
    assert "выключен · есть ошибка" in targets_text(Page([target], 0, 7, 1))
