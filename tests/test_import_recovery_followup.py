"""Committed import batches survive cancellation and repair shared counters."""

import asyncio
import gzip
import itertools

import pytest
from sqlalchemy import select

import proxima_traffic.direct_messages as direct_module
from proxima_traffic.direct_messages import DirectMessageService
from proxima_traffic.models import Subscriber, SubscriberList, SubscriberListStatus
from proxima_traffic.subscriber_import import SubscriberImportError


def _service(app):
    return DirectMessageService(
        app.state.database.session_factory, app.state.gateway,
        app.state.campaign_runner, app.state.settings, worker_id="import-followup",
    )


async def test_broken_reimport_refreshes_other_lists_sharing_updated_profiles(
    app, tmp_path, monkeypatch,
):
    service = _service(app)
    original = tmp_path / "original.jsonl"
    original.write_text('{"id": 90001, "is_premium": false}\n', encoding="utf-8")
    first = await service.import_subscribers(
        original, list_name="First", source_filename=original.name,
    )
    second = await service.import_subscribers(
        original, list_name="Second", source_filename=original.name,
    )
    broken = tmp_path / "broken.jsonl.gz"
    broken.write_bytes(gzip.compress(b'{"id":90001,"is_premium":true}\n')[:-8])
    monkeypatch.setattr(direct_module, "IMPORT_BATCH_SIZE", 1)
    with pytest.raises(SubscriberImportError):
        await service.import_subscribers(broken, list_name="First", source_filename=broken.name)
    async with app.state.database.session_factory() as session:
        assert (await session.scalar(select(Subscriber))).is_premium is True
        for list_id in (first.subscriber_list.id, second.subscriber_list.id):
            audience = await session.get(SubscriberList, list_id)
            assert audience.premium_count == 1
            assert audience.non_premium_count == 0
            assert audience.member_count == 1


async def test_cancelling_import_keeps_saved_batch_available_and_releases_import_lock(
    app, tmp_path, monkeypatch,
):
    service = _service(app)
    source = tmp_path / "large.jsonl"
    source.write_text('{"id":90001,"is_premium":true}\n{"id":90002}\n', encoding="utf-8")
    monkeypatch.setattr(direct_module, "IMPORT_BATCH_SIZE", 1)
    ticks = itertools.count(step=3)
    monkeypatch.setattr(direct_module, "monotonic", lambda: next(ticks))
    entered = asyncio.Event()
    hold = asyncio.Event()

    async def progress(snapshot):
        entered.set()
        await hold.wait()

    task = asyncio.create_task(service.import_subscribers(
        source, list_name="Cancelled import", source_filename=source.name, on_progress=progress,
    ))
    try:
        await asyncio.wait_for(entered.wait(), timeout=5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not service._import_lock.locked()
        async with app.state.database.session_factory() as session:
            audience = await session.scalar(select(SubscriberList))
            assert audience.status == SubscriberListStatus.READY
            assert audience.member_count == audience.premium_count == 1
            assert audience.last_error
        imported = await service.import_subscribers(
            source, list_name="Cancelled import", source_filename=source.name,
        )
        assert imported.subscriber_list.member_count == 2
        assert imported.subscriber_list.last_error is None
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
