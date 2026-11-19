"""Cancellation must close clients that have not reached the shared cache."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import telethon

from proxima_traffic.config import Settings
from proxima_traffic.live_gateway import TelethonGateway


def _gateway():
    gateway = TelethonGateway.__new__(TelethonGateway)
    gateway._settings = Settings(account_require_proxy=False)
    gateway._account_service = SimpleNamespace(
        load_session=AsyncMock(return_value=SimpleNamespace(
            session_string="", api_id=12345, api_hash="test-hash",
        )),
    )
    gateway._resolve_proxy = AsyncMock(return_value=None)
    gateway._clients = {}
    gateway._client_generations = {}
    gateway._entity_cache = {}
    gateway._joined = set()
    return gateway


@pytest.mark.parametrize("stage", ["connect", "authorize"])
async def test_cancelled_connection_closes_its_background_tasks(monkeypatch, stage):
    entered = asyncio.Event()
    hold = asyncio.Event()

    class Client:
        disconnected = False
        background = None

        async def connect(self):
            self.background = asyncio.create_task(hold.wait())
            if stage == "connect":
                entered.set()
                await hold.wait()

        async def is_user_authorized(self):
            entered.set()
            await hold.wait()

        async def disconnect(self):
            self.disconnected = True
            if self.background is not None:
                self.background.cancel()
                await asyncio.gather(self.background, return_exceptions=True)

    client = Client()
    monkeypatch.setattr(telethon, "TelegramClient", lambda *args, **kwargs: client)
    gateway = _gateway()
    task = asyncio.create_task(gateway._build_client(7))
    try:
        await asyncio.wait_for(entered.wait(), timeout=2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert client.disconnected
        assert client.background.done()
        assert not gateway._clients
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await client.disconnect()


@pytest.mark.parametrize("cancel", [False, True], ids=["generation-error", "cancel"])
async def test_unpublished_client_is_closed_if_generation_read_is_interrupted(cancel):
    gateway = _gateway()
    entered = asyncio.Event()
    hold = asyncio.Event()
    calls = 0
    client = SimpleNamespace(disconnect=AsyncMock())

    async def generation(account_id):
        nonlocal calls
        calls += 1
        if calls == 1:
            return 0
        entered.set()
        if cancel:
            await hold.wait()
        raise RuntimeError("generation read failed")

    gateway._account_connection_generation = generation
    gateway._build_client = AsyncMock(return_value=client)
    task = asyncio.create_task(gateway._ensure_client(7))
    try:
        await asyncio.wait_for(entered.wait(), timeout=2)
        if cancel:
            task.cancel()
        with pytest.raises(asyncio.CancelledError if cancel else RuntimeError):
            await task
        client.disconnect.assert_awaited_once()
        assert not gateway._clients
        assert not gateway._client_generations
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
