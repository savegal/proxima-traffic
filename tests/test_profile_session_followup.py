"""A profile change must stay bound to the session observed before preparation."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from telethon import functions, types

import proxima_traffic.accounts as accounts_module
from proxima_traffic.accounts import AccountProfileError, AccountSessionChangedError
from proxima_traffic.models import Account, utc_now


@pytest.mark.parametrize("action", ["name", "username", "about", "photo", "delete_photos"])
@pytest.mark.parametrize("replace_session", [False, True], ids=["same-session", "replaced-session"])
async def test_profile_change_cannot_follow_a_replaced_session(
    app, monkeypatch, action, replace_session,
):
    service = app.state.account_service
    async with app.state.database.session_factory() as session:
        account = Account(
            label="Profile session", telegram_user_id=10001, ownership_confirmed=True,
            session_encrypted="original-encrypted-session",
        )
        session.add(account)
        await session.commit()
        account_id = account.id
    mutations = []
    profile_reads = []
    profile = SimpleNamespace(
        id=10001, first_name="New name", last_name="",
        username="new_name" if action == "username" else None,
        photo=SimpleNamespace(photo_id=55) if action == "photo" else None,
    )

    class Client:
        async def get_me(self):
            return profile

        async def upload_file(self, *args, **kwargs):
            return SimpleNamespace()

        async def get_profile_photos(self, *args, **kwargs):
            profile_reads.append(True)
            if len(profile_reads) > 1:
                return []
            return [types.Photo(
                id=77, access_hash=1, file_reference=b"", date=utc_now(), sizes=[], dc_id=1,
            )]

        async def __call__(self, request):
            mutations.append(type(request).__name__)
            if isinstance(request, functions.photos.UploadProfilePhotoRequest):
                return SimpleNamespace(photo=SimpleNamespace(id=55))
            if isinstance(request, functions.photos.DeletePhotosRequest):
                return [77]
            return None

    client = Client()

    class Coordinator:
        async def run_account_operation(self, id_, operation):
            assert id_ == account_id
            result = await operation(client)
            return profile, result

    service.bind_client_coordinator(Coordinator())
    monkeypatch.setattr(accounts_module, "_read_profile_about", AsyncMock(return_value="New bio"))
    observed = service._observation_fingerprint
    replaced = False

    async def observe(id_):
        nonlocal replaced
        value = await observed(id_)
        if replace_session and not replaced:
            async with app.state.database.session_factory() as session:
                stored = await session.get(Account, id_)
                stored.session_encrypted = "replacement-encrypted-session"
                await session.commit()
            replaced = True
        return value

    monkeypatch.setattr(service, "_observation_fingerprint", observe)

    async def apply():
        if action == "name":
            return await service.update_profile_name(account_id, first_name="New name")
        if action == "username":
            return await service.update_profile_username(account_id, username="new_name")
        if action == "about":
            return await service.update_profile_about(account_id, about="New bio")
        if action == "photo":
            return await service.update_profile_photo(
                account_id, photo_bytes=b"test-photo", file_name="avatar.jpg",
            )
        return await service.delete_profile_photos(account_id)

    if replace_session:
        with pytest.raises((AccountProfileError, AccountSessionChangedError)):
            await apply()
        assert mutations == []
        assert profile_reads == []
    else:
        await apply()
        assert len(mutations) == 1
