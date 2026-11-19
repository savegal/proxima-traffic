"""Saved content edits preserve concurrent variants and explain invalid removal."""

import pytest
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from proxima_traffic.api import get_session
from proxima_traffic.bot.repository import AdminRepository
from proxima_traffic.content import StoredMedia
from proxima_traffic.db import is_transient_sqlite_lock
from proxima_traffic.models import Account, Campaign, CampaignMode, Target
from proxima_traffic.services import ConflictError


async def _campaign(app, *, media_only=False):
    repository = AdminRepository(app.state.database.session_factory)
    async with app.state.database.session_factory() as session:
        account = Account(label="Saved content", ownership_confirmed=True)
        target = Target(chat_ref="@saved_content", title="Content", approved_by_operator=True)
        session.add_all([account, target])
        await session.commit()
        account_id, target_id = account.id, target.id
    campaign = await repository.create_campaign(
        name="Saved content", mode=CampaignMode.BROADCAST,
        primary_account_id=account_id, reply_account_id=None, target_id=target_id,
        target_list_id=None,
        primary_text="" if media_only else "Original",
        primary_media_path="photo.jpg" if media_only else None,
        primary_media_kind="photo" if media_only else None,
    )
    return repository, campaign.id


@pytest.mark.parametrize("api_edit", [False, True], ids=["bot", "api"])
async def test_concurrent_edit_does_not_discard_another_saved_variant(
    app, client, admin_headers, api_edit,
):
    repository, campaign_id = await _campaign(app)
    competed = []

    class ShortWaitSession(AsyncSession):
        async def __aenter__(self):
            await super().__aenter__()
            await self.execute(text("PRAGMA busy_timeout=1"))
            return self

    other = AdminRepository(async_sessionmaker(
        app.state.database.engine, class_=ShortWaitSession, expire_on_commit=False,
    ))

    class CompetingSession(AsyncSession):
        async def get(self, entity, *args, **kwargs):
            result = await super().get(entity, *args, **kwargs)
            if entity is Campaign and not competed:
                try:
                    await other.add_campaign_content_variant(
                        campaign_id, name="Concurrent", text="Concurrent",
                    )
                    competed.append(True)
                except OperationalError as exc:
                    assert is_transient_sqlite_lock(exc)
                    competed.append(False)
            return result

    edit_factory = async_sessionmaker(
        app.state.database.engine, class_=CompetingSession, expire_on_commit=False,
    )
    if api_edit:
        async def session_override():
            async with edit_factory() as session:
                yield session

        app.dependency_overrides[get_session] = session_override
        try:
            response = await client.patch(
                f"/api/v1/campaigns/{campaign_id}", headers=admin_headers,
                json={"primary_text": "Edited primary"},
            )
            assert response.status_code == 200
        finally:
            app.dependency_overrides.pop(get_session, None)
    else:
        editing = AdminRepository(edit_factory)
        await editing.add_campaign_content_variant(
            campaign_id, name="Bot addition", text="Bot addition",
        )
    assert len(competed) == 1
    if not competed[0]:
        await repository.add_campaign_content_variant(
            campaign_id, name="Concurrent", text="Concurrent",
        )
    variants = await repository.campaign_content_variants(campaign_id)
    texts = {variant.text for variant in variants}
    assert "Concurrent" in texts
    assert ("Edited primary" if api_edit else "Bot addition") in texts


async def test_media_only_variant_cannot_lose_its_last_attachment(app):
    repository, campaign_id = await _campaign(app, media_only=True)
    [variant] = await repository.campaign_content_variants(campaign_id)
    with pytest.raises(ConflictError):
        await repository.remove_campaign_variant_media(campaign_id, variant.variant_id, 0)
    [stored] = await repository.campaign_content_variants(campaign_id)
    assert len(stored.media) == 1


async def test_deleting_last_enabled_variant_explains_the_conflict(app):
    repository, campaign_id = await _campaign(app)
    added = await repository.add_campaign_content_variant(
        campaign_id, name="Disabled", text="Disabled",
    )
    await repository.toggle_campaign_content_variant(campaign_id, added.variant_id)
    variants = await repository.campaign_content_variants(campaign_id)
    with pytest.raises(ConflictError):
        await repository.delete_campaign_content_variant(campaign_id, variants[0].variant_id)
    stored = await repository.campaign_content_variants(campaign_id)
    assert len(stored) == 2
    assert stored[0].enabled


async def test_removing_media_with_remaining_text_still_works(app):
    repository, campaign_id = await _campaign(app)
    [variant] = await repository.campaign_content_variants(campaign_id)
    await repository.add_campaign_variant_media(
        campaign_id, variant.variant_id, StoredMedia("photo.jpg", "photo", "Photo", 1),
    )
    updated = await repository.remove_campaign_variant_media(campaign_id, variant.variant_id, 0)
    assert updated.text == "Original"
    assert updated.media == ()
