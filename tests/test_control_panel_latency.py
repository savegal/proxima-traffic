import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiogram import Bot, Router
from aiogram.exceptions import TelegramBadRequest, TelegramNetworkError, TelegramRetryAfter
from aiogram.types import CallbackQuery, Chat, Message, User

import proxima_traffic.bot.app as bot_app
import proxima_traffic.bot.middleware as control_middleware
from proxima_traffic.bot.handlers import open_direct_launches
from proxima_traffic.bot.keyboards import main_menu
from proxima_traffic.bot.middleware import CallbackTimingMiddleware, callback_is_current
from proxima_traffic.bot.panel import edit_panel_message
from proxima_traffic.bot.repository import AdminRepository
from proxima_traffic.direct_messages import DirectMessageService
from proxima_traffic.story_tagging import StoryTaggingService
from proxima_traffic.story_viewer import StoryViewerService
from proxima_traffic.subscriber_invites import SubscriberInviteService


def _callback(callback_id: str, data: str = "dm:launches:0") -> CallbackQuery:
    return CallbackQuery.model_construct(
        id=callback_id,
        from_user=User.model_construct(id=7, is_bot=False, first_name="Admin"),
        chat_instance="test",
        data=data,
        message=Message.model_construct(
            message_id=11,
            date=datetime.now(UTC),
            chat=Chat.model_construct(id=7, type="private"),
        ),
    )


async def test_direct_launch_navigation_acknowledges_before_database_work(monkeypatch) -> None:
    events: list[str] = []

    class Callback:
        data = "dm:launches:0"

        async def answer(self, **kwargs) -> None:
            del kwargs
            events.append("ack")

    class DirectMessages:
        async def list_launches(self, page: int, page_size: int):
            del page, page_size
            events.append("data")
            return [], 0

    async def capture_edit(*args, **kwargs) -> None:
        del args, kwargs
        events.append("edit")

    monkeypatch.setattr("proxima_traffic.bot.handlers._edit_callback", capture_edit)
    await open_direct_launches(Callback(), DirectMessages())  # type: ignore[arg-type]
    assert events == ["ack", "data", "edit"]


async def test_new_callback_fences_older_screen_update() -> None:
    middleware = CallbackTimingMiddleware()
    first = _callback("first")
    second = _callback("second")
    first_started = asyncio.Event()
    allow_first_to_finish = asyncio.Event()
    observed: list[bool] = []

    async def first_handler(event, data):
        del data
        first_started.set()
        await allow_first_to_finish.wait()
        observed.append(callback_is_current(event))

    async def second_handler(event, data):
        del data
        observed.append(callback_is_current(event))

    first_task = asyncio.create_task(middleware(first_handler, first, {}))
    await first_started.wait()
    await middleware(second_handler, second, {})
    allow_first_to_finish.set()
    await first_task
    assert observed == [True, False]


@pytest.mark.parametrize(
    "error", [TelegramNetworkError(method=None, message="timeout"), TimeoutError()]
)
async def test_navigation_survives_failed_callback_acknowledgement(monkeypatch, error):
    callback = SimpleNamespace(answer=AsyncMock(side_effect=error), data="dm:launches:0")
    service = SimpleNamespace(list_launches=AsyncMock(return_value=([], 0)))
    edit = AsyncMock()
    monkeypatch.setattr("proxima_traffic.bot.handlers._edit_callback", edit)
    await open_direct_launches(callback, service)
    service.list_launches.assert_awaited_once()
    edit.assert_awaited_once()


async def test_hung_callback_acknowledgement_does_not_hold_navigation(monkeypatch):
    cancelled = asyncio.Event()

    async def stalled_answer(**kwargs):
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    callback = SimpleNamespace(answer=stalled_answer, data="dm:launches:0")
    service = SimpleNamespace(list_launches=AsyncMock(return_value=([], 0)))
    edit = AsyncMock()
    monkeypatch.setattr(control_middleware, "CALLBACK_ACK_TIMEOUT_SECONDS", 0.01, raising=False)
    monkeypatch.setattr("proxima_traffic.bot.handlers._edit_callback", edit)
    await asyncio.wait_for(open_direct_launches(callback, service), timeout=0.3)
    assert cancelled.is_set()
    edit.assert_awaited_once()


async def test_real_dispatcher_opens_menu_despite_callback_network_failure(monkeypatch):
    router = Router()
    router.callback_query.handlers = list(bot_app.router.callback_query.handlers)
    monkeypatch.setattr(bot_app, "router", router)
    dispatcher = bot_app.create_dispatcher(frozenset({7}))
    dispatcher.errors.handlers.clear()
    bot = Bot("123456:test-callback-transport")
    monkeypatch.setattr(
        CallbackQuery,
        "answer",
        AsyncMock(side_effect=TelegramNetworkError(method=None, message="ack failed")),
    )
    edit = AsyncMock()
    monkeypatch.setattr(Message, "edit_text", edit)
    from aiogram.types import Update

    try:
        await dispatcher.feed_update(
            bot,
            Update(update_id=1, callback_query=_callback("menu-network", "menu:guide")),
            repository=object(),
            settings=object(),
            proxy_service=object(),
            worker_supervisor=object(),
        )
        edit.assert_awaited_once()
    finally:
        await dispatcher.fsm.close()
        await bot.session.close()


async def test_callback_acknowledgement_preserves_cancellation():
    callback = SimpleNamespace(answer=AsyncMock(side_effect=asyncio.CancelledError()))
    with pytest.raises(asyncio.CancelledError):
        await control_middleware.acknowledge_callback(callback)


async def test_pending_background_ack_does_not_block_or_duplicate_foreground_ack():
    started = asyncio.Event()
    finish = asyncio.Event()

    async def answer(**kwargs):
        started.set()
        await finish.wait()

    callback = SimpleNamespace(answer=AsyncMock(side_effect=answer))
    timing = control_middleware.CallbackTiming("menu:guide", 0)
    token = control_middleware._callback_timing.set(timing)
    task = asyncio.create_task(control_middleware.acknowledge_callback(callback))
    try:
        await started.wait()
        assert await control_middleware.acknowledge_callback(callback) is False
        callback.answer.assert_awaited_once()
        finish.set()
        assert await task is True
        assert timing.acknowledged and timing.pending_acknowledgements == 0
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        control_middleware._callback_timing.reset(token)


async def test_slow_acknowledgement_does_not_delay_screen_data(monkeypatch):
    started = asyncio.Event()
    release = asyncio.Event()
    data_ready = asyncio.Event()

    async def answer(**kwargs):
        started.set()
        await release.wait()

    monkeypatch.setattr(CallbackQuery, "answer", AsyncMock(side_effect=answer))
    service = SimpleNamespace(list_launches=AsyncMock(return_value=([], 0)))

    async def edit(*args, **kwargs):
        data_ready.set()

    monkeypatch.setattr("proxima_traffic.bot.handlers._edit_callback", edit)

    async def handler(callback, data):
        await open_direct_launches(callback, service)

    task = asyncio.create_task(
        CallbackTimingMiddleware(frozenset({7}))(handler, _callback("slow-ack"), {})
    )
    try:
        await asyncio.wait_for(data_ready.wait(), timeout=0.2)
        await asyncio.wait_for(started.wait(), timeout=0.2)
        assert not task.done()
        service.list_launches.assert_awaited_once()
    finally:
        release.set()
        await task


async def test_page_counter_cannot_suppress_a_pending_screen(monkeypatch):
    middleware = CallbackTimingMiddleware(frozenset({7}))
    entered = asyncio.Event()
    release = asyncio.Event()
    observed = []
    counter_handler = AsyncMock()
    monkeypatch.setattr(CallbackQuery, "answer", AsyncMock())

    async def handler(callback, data):
        entered.set()
        await release.wait()
        observed.append(callback_is_current(callback))

    task = asyncio.create_task(middleware(handler, _callback("screen"), {}))
    await entered.wait()
    try:
        await middleware(counter_handler, _callback("counter", "noop"), {})
        counter_handler.assert_not_awaited()
    finally:
        release.set()
        await task
    assert observed == [True]


async def test_latest_menu_navigation_releases_a_slow_previous_menu(monkeypatch):
    middleware = CallbackTimingMiddleware(frozenset({7}))
    entered = asyncio.Event()
    cancelled = asyncio.Event()
    second_entered = asyncio.Event()
    lock = asyncio.Lock()
    monkeypatch.setattr(CallbackQuery, "answer", AsyncMock())

    async def first_handler(callback, data):
        async with lock:
            entered.set()
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()

    async def second_handler(callback, data):
        async with lock:
            second_entered.set()

    first = asyncio.create_task(
        middleware(first_handler, _callback("slow-menu", "menu:runs:0"), {})
    )
    await entered.wait()
    try:
        await asyncio.wait_for(
            middleware(second_handler, _callback("latest-menu", "menu:accounts:0"), {}),
            timeout=0.3,
        )
        await first
        assert cancelled.is_set() and second_entered.is_set()
        assert not control_middleware._navigation_tasks
    finally:
        first.cancel()
        await asyncio.gather(first, return_exceptions=True)


async def test_navigation_preserves_a_running_action(monkeypatch):
    middleware = CallbackTimingMiddleware(frozenset({7}))
    entered = asyncio.Event()
    release = asyncio.Event()
    finished = []
    monkeypatch.setattr(CallbackQuery, "answer", AsyncMock())

    async def action(callback, data):
        entered.set()
        await release.wait()
        finished.append("action")

    task = asyncio.create_task(
        middleware(action, _callback("save", "account:names:apply"), {})
    )
    await entered.wait()
    try:
        await middleware(AsyncMock(), _callback("menu", "menu:accounts:0"), {})
        assert not task.done()
    finally:
        release.set()
        await task
    assert finished == ["action"]


@pytest.mark.parametrize("error", [
    TelegramNetworkError(method=None, message="connection lost"),
    TimeoutError(),
    TelegramRetryAfter(method=None, message="rate limited", retry_after=0),
])
async def test_screen_edit_retries_a_temporary_failure(error):
    message = SimpleNamespace(edit_text=AsyncMock(side_effect=[error, None]))
    assert await edit_panel_message(message, "Screen", None, is_current=lambda: True)
    assert message.edit_text.await_count == 2


async def test_screen_edit_drops_retry_when_another_button_was_clicked():
    current = True

    async def edit(*args, **kwargs):
        nonlocal current
        current = False
        raise TelegramNetworkError(method=None, message="connection lost")

    message = SimpleNamespace(edit_text=AsyncMock(side_effect=edit))
    assert not await edit_panel_message(message, "Old screen", None, is_current=lambda: current)
    message.edit_text.assert_awaited_once()


async def test_screen_edit_timeout_releases_the_operator_lock(monkeypatch):
    async def edit(*args, **kwargs):
        await asyncio.Event().wait()

    monkeypatch.setattr("proxima_traffic.bot.panel.PANEL_EDIT_TIMEOUT_SECONDS", 0.01)
    message = SimpleNamespace(edit_text=AsyncMock(side_effect=edit))
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(
            edit_panel_message(message, "Screen", None, is_current=lambda: True), timeout=0.2
        )
    assert message.edit_text.await_count == 2


async def test_unchanged_screen_is_successful_without_creating_a_message():
    message = SimpleNamespace(
        edit_text=AsyncMock(side_effect=TelegramBadRequest(
            method=None, message="message is not modified",
        )),
        answer=AsyncMock(),
    )
    assert await edit_panel_message(message, "Screen", None, is_current=lambda: True)
    message.edit_text.assert_awaited_once()
    message.answer.assert_not_awaited()


async def test_all_main_menu_sections_update_through_the_real_dispatcher(app, monkeypatch):
    router = Router()
    router.callback_query.handlers = list(bot_app.router.callback_query.handlers)
    monkeypatch.setattr(bot_app, "router", router)
    dispatcher = bot_app.create_dispatcher(frozenset({7}))
    dispatcher.errors.handlers.clear()
    bot = Bot("123456:test-menu-navigation")
    edit = AsyncMock()
    monkeypatch.setattr(CallbackQuery, "answer", AsyncMock())
    monkeypatch.setattr(Message, "edit_text", edit)
    factory = app.state.database.session_factory
    settings = app.state.settings
    gateway = app.state.gateway
    runner = app.state.campaign_runner
    dependencies = {
        "repository": AdminRepository(factory),
        "settings": settings,
        "proxy_service": app.state.proxy_service,
        "worker_supervisor": app.state.worker_supervisor,
        "channel_comments": app.state.channel_comments,
        "participant_reactions": app.state.participant_reactions,
        "direct_messages": DirectMessageService(
            factory, gateway, runner, settings, worker_id="test-menu-direct",
        ),
        "subscriber_invites": SubscriberInviteService(
            factory, gateway, runner, settings, worker_id="test-menu-invites",
        ),
        "story_tagging": StoryTaggingService(factory, gateway, settings),
        "story_viewer": StoryViewerService(factory, gateway, settings),
    }
    from aiogram.types import Update

    try:
        for update_id, button in enumerate(
            (button for row in main_menu().inline_keyboard for button in row
             if button.callback_data != "order:new"),
            start=1,
        ):
            edit.reset_mock()
            await dispatcher.feed_update(
                bot,
                Update(update_id=update_id, callback_query=_callback(
                    f"menu-section-{update_id}", button.callback_data,
                )),
                **dependencies,
            )
            assert edit.await_count == 1, button.callback_data
            assert edit.call_args.kwargs["reply_markup"].inline_keyboard
    finally:
        await dispatcher.fsm.close()
        await bot.session.close()
