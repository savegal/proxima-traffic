import asyncio
from contextlib import asynccontextmanager
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select
from telethon import errors, functions, types

from proxima_traffic.accounts import AccountService
from proxima_traffic.config import Settings
from proxima_traffic.db import Database
from proxima_traffic.gateways import (
    DirectRecipient,
    PermanentGatewayError,
    SentMessage,
    TemporaryGatewayError,
)
from proxima_traffic.live_gateway import TelethonGateway
from proxima_traffic.main import create_app
from proxima_traffic.models import (
    Account,
    AccountStatus,
    Campaign,
    Target,
    TargetAccountState,
    TelegramDeliveryReceipt,
    utc_now,
)
from proxima_traffic.proxies import ProxyRouteUnavailable, ProxyService
from proxima_traffic.services import CampaignRunner, ConflictError


class AccountUnauthorizedGateway:
    async def send_message(self, **kwargs: object) -> SentMessage:
        del kwargs
        raise PermanentGatewayError("session is no longer authorized", code="account_unauthorized")


class AccountBannedInChatGateway:
    async def send_message(self, **kwargs: object) -> SentMessage:
        del kwargs
        raise PermanentGatewayError("account removed from chat", code="account_banned_in_chat")


class MissingDeliveryClient:
    def __init__(self) -> None:
        self.requests: list[object] = []

    async def __call__(self, request: object) -> object:
        self.requests.append(request)
        return types.UpdateShortSentMessage(id=777, pts=1, pts_count=1, date=None)

    async def get_messages(self, entity: object, *, ids: int) -> object | None:
        del entity, ids
        return None


class EmptyDeliveryClient(MissingDeliveryClient):
    async def get_messages(self, entity: object, *, ids: int) -> object | None:
        del entity, ids
        return type("MessageEmpty", (), {"id": 777})()


class ModerationNoticeClient(MissingDeliveryClient):
    async def get_messages(
        self,
        entity: object,
        *,
        ids: int | None = None,
        limit: int | None = None,
    ) -> object | None:
        del entity
        if ids is not None:
            return None
        assert limit is not None
        return [
            SimpleNamespace(
                id=778,
                message="Чтобы писать в чате, подпишитесь на канал и пройдите капчу.",
            )
        ]


class MembershipGateClient:
    def __init__(self, gate_message: object) -> None:
        self.gate_message = gate_message
        self.requests: list[object] = []

    async def get_messages(self, entity: object, *, limit: int) -> list[object]:
        del entity
        assert limit == 50
        return [self.gate_message]

    async def __call__(self, request: object) -> object:
        self.requests.append(request)
        if isinstance(request, functions.channels.GetParticipantRequest):
            raise errors.UserNotParticipantError(None)
        if isinstance(request, functions.channels.JoinChannelRequest):
            return True
        if isinstance(request, functions.messages.GetBotCallbackAnswerRequest):
            return SimpleNamespace(message="Access confirmed")
        raise AssertionError(f"unexpected request: {request!r}")


class DiscussionMembershipClient:
    def __init__(self) -> None:
        self.requests: list[object] = []

    async def __call__(self, request: object) -> object:
        self.requests.append(request)
        if isinstance(request, functions.channels.GetParticipantRequest):
            raise errors.UserNotParticipantError(None)
        if isinstance(request, functions.channels.JoinChannelRequest):
            return True
        raise AssertionError(f"unexpected request: {request!r}")


class DuplicateDeliveryClient:
    async def __call__(self, request: object) -> object:
        del request
        raise errors.RandomIdDuplicateError(None)

    async def iter_messages(self, entity: object, *, limit: int):
        del entity, limit
        yield type(
            "RecoveredMessage",
            (),
            {
                "id": 778,
                "message": "hello",
                "reply_to": None,
                "date": utc_now(),
                "out": True,
            },
        )()


class InvalidCommentClient:
    async def __call__(self, request: object) -> object:
        del request
        raise errors.MessageIdInvalidError(None)


class TypingClient:
    def __init__(self) -> None:
        self.requests: list[object] = []

    async def __call__(self, request: object) -> object:
        self.requests.append(request)
        return True


class ChannelPostScanClient:
    def __init__(self) -> None:
        self.arguments: dict[str, object] | None = None

    async def iter_messages(
        self,
        entity: object,
        **kwargs: object,
    ):
        self.arguments = {
            "entity": entity,
            **kwargs,
        }
        if kwargs["limit"] == 1:
            yield SimpleNamespace(id=52, date=utc_now(), action=None, sender_id=8002)
            return
        yield SimpleNamespace(id=51, date=utc_now(), action=None, sender_id=8001)
        yield SimpleNamespace(id=52, date=utc_now(), action=None, sender_id=8002)


class InMemoryAccountLeaseCoordinator:
    @asynccontextmanager
    async def hold(self, account_id: int):
        del account_id
        yield "test-account-lease"


def _gateway(settings: Settings) -> TelethonGateway:
    gateway = object.__new__(TelethonGateway)
    gateway._settings = settings
    gateway._account_leases = InMemoryAccountLeaseCoordinator()
    return gateway


def _channel_gateway(settings: Settings) -> TelethonGateway:
    gateway = _gateway(settings)
    gateway._locks = {}
    gateway._global_lock = asyncio.Lock()
    return gateway


def _settings(tmp_path, filename: str) -> Settings:
    return Settings(
        database_url=f"sqlite+aiosqlite:///{tmp_path / filename}",
        admin_api_key="test-admin-key",
        dry_run=True,
        worker_enabled=False,
        account_delivery_verify_delay_seconds=0,
    )


def test_telegram_rpc_errors_are_classified_by_blast_radius(tmp_path) -> None:
    gateway = _gateway(_settings(tmp_path, "rpc-map.db"))

    chat_ban = gateway._map_rpc_error(errors.UserBannedInChannelError(None), context="send")
    assert isinstance(chat_ban, PermanentGatewayError)
    assert chat_ban.code == "account_banned_in_chat"

    write_forbidden = gateway._map_rpc_error(
        errors.ChatSendPlainForbiddenError(None), context="send"
    )
    assert isinstance(write_forbidden, PermanentGatewayError)
    assert write_forbidden.code == "account_send_forbidden"

    folder_limit = gateway._map_rpc_error(
        errors.RPCError(None, "CHATLISTS_TOO_MUCH", 400), context="join"
    )
    assert isinstance(folder_limit, PermanentGatewayError)
    assert folder_limit.code == "account_chatlist_limit"

    admin_required = gateway._map_rpc_error(errors.ChatAdminRequiredError(None), context="send")
    assert isinstance(admin_required, PermanentGatewayError)
    assert admin_required.code == "account_missing_admin_rights"

    peer_flood = gateway._map_rpc_error(errors.PeerFloodError(None), context="send")
    assert isinstance(peer_flood, PermanentGatewayError)
    assert peer_flood.code == "account_restricted"
    assert peer_flood.retry_after is None

    frozen_account = gateway._map_rpc_error(
        errors.RPCError(None, "USER_FROZEN", 403), context="send"
    )
    assert isinstance(frozen_account, PermanentGatewayError)
    assert frozen_account.code == "account_restricted"

    slow_mode = gateway._map_rpc_error(errors.SlowModeWaitError(None, 17), context="send")
    assert isinstance(slow_mode, TemporaryGatewayError)
    assert slow_mode.code == "slow_mode"
    assert slow_mode.retry_after == 17

    short_flood = gateway._map_rpc_error(errors.FloodWaitError(None, 17), context="send")
    assert isinstance(short_flood, TemporaryGatewayError)
    assert short_flood.code == "flood_wait"
    assert short_flood.retry_after == 500

    gateway._settings.max_flood_wait_seconds = 10
    long_flood = gateway._map_rpc_error(errors.FloodWaitError(None, 90_000), context="send")
    assert isinstance(long_flood, TemporaryGatewayError)
    assert long_flood.code == "flood_wait"
    assert long_flood.retry_after == 108_000

    join_request = gateway._map_rpc_error(errors.InviteRequestSentError(None), context="join")
    assert isinstance(join_request, TemporaryGatewayError)
    assert join_request.code == "join_request_pending"
    assert join_request.retry_after == gateway._settings.membership_gate_retry_delay_seconds

    too_many_chats = gateway._map_rpc_error(errors.ChannelsTooMuchError(None), context="join")
    assert isinstance(too_many_chats, PermanentGatewayError)
    assert too_many_chats.code == "account_join_limit"

    normalized = PermanentGatewayError("folder expired", code="target_unavailable")
    assert gateway._map_rpc_error(normalized, context="join") is normalized

    direct_peer = gateway._map_rpc_error(errors.PeerIdInvalidError(None), context="direct_message")
    assert isinstance(direct_peer, PermanentGatewayError)
    assert direct_peer.code == "recipient_unresolvable"

    reaction_disabled = gateway._map_rpc_error(
        errors.RPCError(None, "CHAT_REACTIONS_NONE", 400),
        context="reaction",
    )
    assert isinstance(reaction_disabled, PermanentGatewayError)
    assert reaction_disabled.code == "reaction_unavailable"

    invalid_reaction = gateway._map_rpc_error(
        errors.ReactionInvalidError(None),
        context="reaction",
    )
    assert isinstance(invalid_reaction, PermanentGatewayError)
    assert invalid_reaction.code == "reaction_unavailable"

    invite_privacy = gateway._map_rpc_error(
        errors.UserPrivacyRestrictedError(None),
        context="subscriber_invite",
    )
    assert isinstance(invite_privacy, PermanentGatewayError)
    assert invite_privacy.code == "invite_recipient_privacy"

    invite_rights = gateway._map_rpc_error(
        errors.ChatAdminRequiredError(None),
        context="subscriber_invite",
    )
    assert isinstance(invite_rights, PermanentGatewayError)
    assert invite_rights.code == "invite_destination_rights"

    invite_limit = gateway._map_rpc_error(
        errors.UserChannelsTooMuchError(None),
        context="subscriber_invite",
    )
    assert isinstance(invite_limit, PermanentGatewayError)
    assert invite_limit.code == "invite_recipient_limit"

    premium_reaction = gateway._map_rpc_error(
        errors.PremiumAccountRequiredError(None),
        context="reaction",
    )
    assert isinstance(premium_reaction, PermanentGatewayError)
    assert premium_reaction.code == "reaction_unavailable"

    premium_send = gateway._map_rpc_error(
        errors.PremiumAccountRequiredError(None),
        context="send",
    )
    assert isinstance(premium_send, PermanentGatewayError)
    assert premium_send.code == "target_unavailable"

    invalid_premium_emoji = gateway._map_rpc_error(errors.EmojiInvalidError(None), context="send")
    assert isinstance(invalid_premium_emoji, PermanentGatewayError)
    assert invalid_premium_emoji.code == "premium_emoji_unavailable"

    broadcast_reaction = gateway._map_rpc_error(
        errors.BroadcastForbiddenError(None),
        context="reaction",
    )
    assert isinstance(broadcast_reaction, PermanentGatewayError)
    assert broadcast_reaction.code == "reaction_unavailable"

    broadcast_comment = gateway._map_rpc_error(
        errors.BroadcastForbiddenError(None),
        context="channel_comment",
    )
    assert isinstance(broadcast_comment, PermanentGatewayError)
    assert broadcast_comment.code == "comments_unavailable"

    broadcast_send = gateway._map_rpc_error(
        errors.BroadcastForbiddenError(None),
        context="send",
    )
    assert isinstance(broadcast_send, PermanentGatewayError)
    assert broadcast_send.code == "target_unavailable"

    premium_temporarily_unavailable = gateway._map_rpc_error(
        errors.PremiumCurrentlyUnavailableError(None),
        context="send",
    )
    assert isinstance(premium_temporarily_unavailable, TemporaryGatewayError)
    assert premium_temporarily_unavailable.code == "rpc_error"

    frozen_account = gateway._map_rpc_error(
        errors.FrozenParticipantMissingError(None),
        context="send",
    )
    assert isinstance(frozen_account, PermanentGatewayError)
    assert frozen_account.code == "account_restricted"

    lost_after_send = gateway._map_rpc_error(errors.ChannelPrivateError(None), context="verify")
    assert isinstance(lost_after_send, PermanentGatewayError)
    assert lost_after_send.code == "account_chat_access_lost"

    docs_forbidden = gateway._map_rpc_error(
        errors.RPCError(None, "CHAT_SEND_DOCS_FORBIDDEN", 403), context="send"
    )
    assert isinstance(docs_forbidden, PermanentGatewayError)
    assert docs_forbidden.code == "content_forbidden"

    voice_forbidden = gateway._map_rpc_error(
        errors.RPCError(None, "VOICE_MESSAGES_FORBIDDEN", 403), context="send"
    )
    assert isinstance(voice_forbidden, PermanentGatewayError)
    assert voice_forbidden.code == "content_forbidden"

    gifs_forbidden = gateway._map_rpc_error(errors.ChatSendGifsForbiddenError(None), context="send")
    assert isinstance(gifs_forbidden, PermanentGatewayError)
    assert gifs_forbidden.code == "content_forbidden"

    banned_channel = gateway._map_rpc_error(errors.ChannelBannedError(None), context="send")
    assert isinstance(banned_channel, PermanentGatewayError)
    assert banned_channel.code == "target_unavailable"

    published_api_id = gateway._map_rpc_error(errors.ApiIdPublishedFloodError(None), context="send")
    assert isinstance(published_api_id, PermanentGatewayError)
    assert published_api_id.code == "account_dead"

    paid_chat = gateway._map_rpc_error(
        errors.RPCError(None, "ALLOW_PAYMENT_REQUIRED_10", 406), context="send"
    )
    assert isinstance(paid_chat, PermanentGatewayError)
    assert paid_chat.code == "target_unavailable"

    paid_direct_message = gateway._map_rpc_error(
        errors.RPCError(None, "ALLOW_PAYMENT_REQUIRED_10", 403),
        context="direct_message",
    )
    assert isinstance(paid_direct_message, PermanentGatewayError)
    assert paid_direct_message.code == "recipient_paid_message_required"

    premium_only_direct_message = gateway._map_rpc_error(
        errors.RPCError(None, "CONTACT_REQUIRE_PREMIUM", 403),
        context="direct_message",
    )
    assert isinstance(premium_only_direct_message, PermanentGatewayError)
    assert premium_only_direct_message.code == "recipient_requires_premium"

    private_direct_message = gateway._map_rpc_error(
        errors.UserPrivacyRestrictedError(None),
        context="direct_message",
    )
    assert isinstance(private_direct_message, PermanentGatewayError)
    assert private_direct_message.code == "recipient_privacy_restricted"

    unknown_direct_recipient = gateway._map_rpc_error(
        errors.PeerIdInvalidError(None),
        context="direct_message",
    )
    assert isinstance(unknown_direct_recipient, PermanentGatewayError)
    assert unknown_direct_recipient.code == "recipient_unresolvable"

    unknown_direct_forbidden = gateway._map_rpc_error(
        errors.ForbiddenError(None, "FORBIDDEN", 403), context="direct_message"
    )
    assert isinstance(unknown_direct_forbidden, PermanentGatewayError)
    assert unknown_direct_forbidden.code == "telegram_forbidden"

    malformed_request = gateway._map_rpc_error(
        errors.RPCError(None, "MESSAGE_TOO_LONG", 400), context="send"
    )
    assert isinstance(malformed_request, PermanentGatewayError)
    assert malformed_request.code == "request_invalid"

    comments_disabled = gateway._map_rpc_error(
        errors.MessageIdInvalidError(None), context="channel_comment"
    )
    assert isinstance(comments_disabled, PermanentGatewayError)
    assert comments_disabled.code == "comments_unavailable"

    discussion_disabled = gateway._map_rpc_error(
        errors.ChatDiscussionUnallowedError(None), context="channel_comment_preflight"
    )
    assert isinstance(discussion_disabled, PermanentGatewayError)
    assert discussion_disabled.code == "comments_unavailable"

    edit_window_expired = gateway._map_rpc_error(
        errors.MessageEditTimeExpiredError(None), context="channel_comment_edit"
    )
    assert isinstance(edit_window_expired, PermanentGatewayError)
    assert edit_window_expired.code == "comment_edit_unavailable"


async def test_unresolvable_public_target_is_classified_as_unavailable(tmp_path) -> None:
    class Client:
        async def get_entity(self, target_ref: object) -> object:
            assert target_ref == "@removed_public_chat"
            raise ValueError("No user has @removed_public_chat as username")

    gateway = _channel_gateway(_settings(tmp_path, "unavailable-target.db"))
    gateway._entity_cache = {}

    with pytest.raises(PermanentGatewayError) as exc_info:
        await gateway._resolve_entity(Client(), 77, "@removed_public_chat")

    assert exc_info.value.code == "target_unavailable"


async def test_folder_preflight_normalizes_frozen_account_error(tmp_path) -> None:
    """A folder RPC must not leak Telegram's opaque 420 code into pair reports."""

    gateway = _gateway(_settings(tmp_path, "folder-frozen-account.db"))

    async def resolve_folder(*args: object, **kwargs: object) -> tuple[object, bool]:
        del args, kwargs
        raise errors.FrozenMethodInvalidError(None)

    gateway._resolve_folder_target = resolve_folder  # type: ignore[method-assign]
    target = Target(
        id=52,
        chat_ref="@folder_chat",
        title="Folder chat",
        folder_slug="folder-slug",
        telegram_peer_id=5200,
    )

    with pytest.raises(PermanentGatewayError) as raised:
        await gateway._resolve_preflight_entity(object(), 51, target)

    assert raised.value.code == "account_restricted"


@pytest.mark.parametrize("context", ["send", "direct_message", "subscriber_invite"])
@pytest.mark.parametrize(
    "rpc",
    [
        errors.PeerFloodError(None),
        errors.FrozenMethodInvalidError(None),
        errors.UserRestrictedError(None),
        errors.RPCError(None, "PEER_FLOOD", 400),
        errors.RPCError(None, "USER_FROZEN", 403),
    ],
)
def test_account_refusals_have_no_invented_retry_time(tmp_path, context, rpc):
    settings = _settings(tmp_path, "no-invented-wait.db")
    settings.account_restriction_cooldown_hours = 0
    gateway = _gateway(settings)
    refusal = gateway._map_rpc_error(rpc, context=context)
    assert refusal.code == "account_restricted"
    assert refusal.retryable is False
    assert refusal.retry_after is None


def test_operator_can_opt_into_a_local_restriction_pause(tmp_path):
    settings = _settings(tmp_path, "opt-in-wait.db")
    settings.account_restriction_cooldown_hours = 1
    refusal = _gateway(settings)._map_rpc_error(errors.PeerFloodError(None), context="send")
    assert refusal.retryable is True
    assert refusal.retry_after == 3600


@pytest.mark.asyncio
async def test_direct_access_hash_resolution_still_loads_full_profile() -> None:
    class Client:
        def __init__(self) -> None:
            self.resolved: list[object] = []

        async def get_entity(self, entity: object) -> object:
            self.resolved.append(entity)
            return SimpleNamespace(
                id=99001,
                username="resolved_user",
                premium=True,
                bot=False,
                deleted=False,
                self=False,
            )

    client = Client()
    entity, profile = await TelethonGateway._resolve_direct_recipient(
        client,
        DirectRecipient(telegram_user_id=99001, username=None, access_hash=123456),
    )

    assert entity.user_id == 99001
    assert profile.username == "resolved_user"
    assert len(client.resolved) == 1


@pytest.mark.asyncio
async def test_invite_recipient_resolution_uses_determinate_invite_codes() -> None:
    class UnknownClient:
        async def get_input_entity(self, telegram_user_id: int) -> object:
            del telegram_user_id
            raise ValueError("unknown peer")

    with pytest.raises(PermanentGatewayError) as unresolved:
        await TelethonGateway._resolve_direct_recipient(
            UnknownClient(),
            DirectRecipient(telegram_user_id=99002),
            for_invite=True,
        )
    assert unresolved.value.code == "invite_recipient_unresolvable"

    class DeletedClient:
        async def get_entity(self, username: str) -> object:
            assert username == "gone_user"
            return SimpleNamespace(
                id=99003,
                username=username,
                bot=False,
                deleted=True,
                self=False,
            )

    with pytest.raises(PermanentGatewayError) as unavailable:
        await TelethonGateway._resolve_direct_recipient(
            DeletedClient(),
            DirectRecipient(telegram_user_id=99003, username="gone_user"),
            for_invite=True,
        )
    assert unavailable.value.code == "invite_recipient_unavailable"


async def test_delivery_verification_detects_missing_message(tmp_path) -> None:
    gateway = _gateway(_settings(tmp_path, "delivery.db"))
    client = MissingDeliveryClient()

    with pytest.raises(PermanentGatewayError) as raised:
        await gateway._send(
            client,
            types.InputPeerSelf(),
            "hello",
            None,
            "stable-delivery-key",
        )

    assert raised.value.code == "post_deleted_by_moderation"
    assert raised.value.external_message_id == 777
    request = client.requests[0]
    assert isinstance(request, functions.messages.SendMessageRequest)
    assert request.random_id == gateway._message_random_id("stable-delivery-key")


@pytest.mark.parametrize("html_text", [None, "<b>hello</b>"])
async def test_duplicate_random_id_does_not_adopt_a_matching_history_message(
    tmp_path, html_text
) -> None:
    gateway = _gateway(_settings(tmp_path, "duplicate-delivery.db"))
    with pytest.raises(PermanentGatewayError) as raised:
        await gateway._send(
            DuplicateDeliveryClient(),
            types.InputPeerSelf(),
            "hello",
            None,
            "stable-idempotency-key",
            html_text=html_text,
        )
    assert raised.value.code == "delivery_unconfirmed"
    assert raised.value.external_message_id is None


async def test_telethon_parser_preserves_premium_emoji_entities(tmp_path) -> None:
    gateway = _gateway(_settings(tmp_path, "premium-emoji-parser.db"))
    emoji_id = 543210987654321

    text, entities = await gateway._parse_html_message(
        object(),
        f'<b>Готово</b> <tg-emoji emoji-id="{emoji_id}">⭐</tg-emoji>',
    )

    assert text == "Готово ⭐"
    custom = [entity for entity in entities if isinstance(entity, types.MessageEntityCustomEmoji)]
    assert len(custom) == 1
    assert custom[0].document_id == emoji_id


async def test_confirmed_durable_receipt_prevents_a_second_telegram_send(tmp_path) -> None:
    database = Database(f"sqlite+aiosqlite:///{tmp_path / 'durable-receipt.db'}")
    await database.create_schema()
    try:
        gateway = _gateway(_settings(tmp_path, "durable-receipt.db"))
        gateway._session_factory = database.session_factory
        await gateway._delivery_receipt("durable-idempotency-key")
        async with database.session_factory() as session:
            receipt = await session.scalar(select(TelegramDeliveryReceipt))
            assert receipt is not None
            receipt.first_attempt_at = utc_now() - timedelta(minutes=10)
            receipt.external_message_id = 778
            await session.commit()
        client = SimpleNamespace(get_messages=AsyncMock(return_value=SimpleNamespace(id=778)))
        sent = await gateway._send(
            client,
            types.InputPeerSelf(),
            "hello",
            None,
            "durable-idempotency-key",
        )

        assert sent.message_id == 778
        client.get_messages.assert_awaited_once()
        async with database.session_factory() as session:
            receipt = await session.scalar(select(TelegramDeliveryReceipt))
            assert receipt is not None
            assert receipt.external_message_id == 778
    finally:
        await database.dispose()


async def test_channel_comment_send_keeps_its_error_context(tmp_path) -> None:
    gateway = _gateway(_settings(tmp_path, "channel-comment-context.db"))

    with pytest.raises(PermanentGatewayError) as raised:
        await gateway._send(
            InvalidCommentClient(),
            types.InputPeerSelf(),
            "comment",
            123,
            "channel-comment-context",
            error_context="channel_comment",
        )

    assert raised.value.code == "comments_unavailable"


async def test_channel_comment_rejects_mismatched_formatted_text_before_network(tmp_path) -> None:
    gateway = _gateway(_settings(tmp_path, "comment-formatted-mismatch.db"))

    with pytest.raises(PermanentGatewayError) as raised:
        await gateway.send_channel_comment(
            account=Account(id=91, label="commenter", ownership_confirmed=True),
            channel_ref="@comment_channel",
            channel_post_id=7,
            text="Обычный текст",
            html_text="Другой текст",
            idempotency_key="comment-formatted-mismatch",
        )

    assert raised.value.code == "comment_invalid"


async def test_typing_status_uses_the_visible_text_length(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, "typing.db")
    settings.account_typing_min_seconds = 0
    settings.account_typing_max_seconds = 10
    settings.account_typing_characters_per_second = 10
    gateway = _gateway(settings)
    client = TypingClient()
    pauses: list[float] = []

    async def capture_pause(seconds: float) -> None:
        pauses.append(seconds)

    monkeypatch.setattr("proxima_traffic.live_gateway.asyncio.sleep", capture_pause)

    await gateway._show_typing_before_send(client, types.InputPeerSelf(), text="x" * 25)

    assert len(client.requests) == 1
    request = client.requests[0]
    assert isinstance(request, functions.messages.SetTypingRequest)
    assert isinstance(request.action, types.SendMessageTypingAction)
    assert pauses == [2.5]


async def test_typing_status_refreshes_for_long_visible_text(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, "typing-long.db")
    settings.account_typing_min_seconds = 0
    settings.account_typing_max_seconds = 10
    settings.account_typing_characters_per_second = 10
    gateway = _gateway(settings)
    client = TypingClient()
    pauses: list[float] = []

    async def capture_pause(seconds: float) -> None:
        pauses.append(seconds)

    monkeypatch.setattr("proxima_traffic.live_gateway.asyncio.sleep", capture_pause)

    await gateway._show_typing_before_send(client, types.InputPeerSelf(), text="x" * 65)

    assert len(client.requests) == 2
    assert pauses == [4.0, 2.5]


async def test_typing_status_can_be_disabled(tmp_path) -> None:
    settings = _settings(tmp_path, "typing-disabled.db")
    settings.account_typing_enabled = False
    gateway = _gateway(settings)
    client = TypingClient()

    await gateway._show_typing_before_send(client, types.InputPeerSelf())

    assert client.requests == []


async def test_channel_scan_reads_forward_from_last_seen_post(tmp_path) -> None:
    gateway = _channel_gateway(_settings(tmp_path, "channel-scan.db"))
    client = ChannelPostScanClient()
    channel = SimpleNamespace(broadcast=True, title="Новости")

    async def ensure_client(account_id: int) -> ChannelPostScanClient:
        assert account_id == 91
        return client

    async def resolve_entity(
        resolved_client: object,
        account_id: int,
        channel_ref: str,
    ) -> object:
        assert resolved_client is client
        assert account_id == 91
        assert channel_ref == "@news_channel"
        return channel

    gateway._ensure_client = ensure_client  # type: ignore[method-assign]
    gateway._resolve_entity = resolve_entity  # type: ignore[method-assign]
    account = Account(id=91, label="scan-account", ownership_confirmed=True)

    scan = await gateway.scan_channel_posts(
        account=account,
        channel_ref="@news_channel",
        after_message_id=50,
        limit=30,
    )

    assert client.arguments is not None
    assert client.arguments["limit"] == 30
    assert client.arguments["min_id"] == 50
    assert client.arguments["reverse"] is True
    assert [post.message_id for post in scan.posts] == [51, 52]


async def test_channel_scan_collapses_media_album_to_one_comment_target(tmp_path) -> None:
    gateway = _channel_gateway(_settings(tmp_path, "channel-album-scan.db"))
    channel = SimpleNamespace(broadcast=True, title="Новости")

    class AlbumClient:
        async def iter_messages(self, entity: object, **kwargs: object):
            assert entity is channel
            assert kwargs == {"limit": 30, "min_id": 50, "reverse": True}
            yield SimpleNamespace(id=51, date=utc_now(), action=None, grouped_id=777)
            yield SimpleNamespace(id=52, date=utc_now(), action=None, grouped_id=777)
            yield SimpleNamespace(id=53, date=utc_now(), action=None, grouped_id=None)

    client = AlbumClient()

    async def ensure_client(account_id: int) -> AlbumClient:
        assert account_id == 92
        return client

    async def resolve_entity(*args: object) -> object:
        del args
        return channel

    gateway._ensure_client = ensure_client  # type: ignore[method-assign]
    gateway._resolve_entity = resolve_entity  # type: ignore[method-assign]

    scan = await gateway.scan_channel_posts(
        account=Account(id=92, label="album-scan", ownership_confirmed=True),
        channel_ref="@album_channel",
        after_message_id=50,
        limit=30,
    )

    assert [post.message_id for post in scan.posts] == [51, 53]


async def test_channel_scan_bootstrap_reads_only_the_current_newest_post(tmp_path) -> None:
    gateway = _channel_gateway(_settings(tmp_path, "channel-bootstrap.db"))
    client = ChannelPostScanClient()
    channel = SimpleNamespace(broadcast=True, title="Новости")

    async def ensure_client(account_id: int) -> ChannelPostScanClient:
        assert account_id == 94
        return client

    async def resolve_entity(
        resolved_client: object,
        account_id: int,
        channel_ref: str,
    ) -> object:
        assert resolved_client is client
        assert account_id == 94
        assert channel_ref == "@bootstrap_channel"
        return channel

    gateway._ensure_client = ensure_client  # type: ignore[method-assign]
    gateway._resolve_entity = resolve_entity  # type: ignore[method-assign]
    account = Account(id=94, label="bootstrap-account", ownership_confirmed=True)

    scan = await gateway.scan_channel_posts(
        account=account,
        channel_ref="@bootstrap_channel",
        after_message_id=0,
        limit=30,
        bootstrap=True,
    )

    assert client.arguments == {"entity": channel, "limit": 1}
    assert [post.message_id for post in scan.posts] == [52]


async def test_channel_scan_bootstrap_preserves_posts_after_rule_was_armed(tmp_path) -> None:
    gateway = _channel_gateway(_settings(tmp_path, "channel-armed-bootstrap.db"))
    client = ChannelPostScanClient()
    channel = SimpleNamespace(broadcast=True, title="Новости")
    armed_at = utc_now() - timedelta(minutes=2)

    async def ensure_client(account_id: int) -> ChannelPostScanClient:
        assert account_id == 97
        return client

    async def resolve_entity(*args: object) -> object:
        del args
        return channel

    gateway._ensure_client = ensure_client  # type: ignore[method-assign]
    gateway._resolve_entity = resolve_entity  # type: ignore[method-assign]
    scan = await gateway.scan_channel_posts(
        account=Account(id=97, label="armed-bootstrap", ownership_confirmed=True),
        channel_ref="@armed_bootstrap",
        after_message_id=0,
        limit=30,
        bootstrap=True,
        after_date=armed_at,
    )

    assert client.arguments == {
        "entity": channel,
        "limit": 30,
        "offset_date": armed_at,
        "reverse": True,
    }
    assert [post.message_id for post in scan.posts] == [51, 52]


async def test_channel_comment_preflight_checks_discussion_and_send_rights(tmp_path) -> None:
    gateway = _channel_gateway(_settings(tmp_path, "comment-preflight.db"))
    channel = SimpleNamespace(broadcast=True, title="Новости")
    discussion = object()
    discussion_entity = object()
    checked_entities: list[object] = []

    class PreflightClient:
        async def iter_messages(self, entity: object, **kwargs: object):
            assert entity is channel
            assert kwargs == {"limit": 20}
            yield SimpleNamespace(id=777, date=utc_now(), action=None)

    client = PreflightClient()

    async def ensure_client(account_id: int) -> PreflightClient:
        assert account_id == 98
        return client

    async def resolve_entity(*args: object) -> object:
        del args
        return channel

    async def discussion_for_post(*args: object) -> object:
        del args
        return discussion

    async def resolve_discussion_entity(*args: object) -> tuple[object, int]:
        assert args[-1] is discussion
        return discussion_entity, 778

    def ensure_can_send(entity: object) -> None:
        checked_entities.append(entity)

    gateway._ensure_client = ensure_client  # type: ignore[method-assign]
    gateway._resolve_entity = resolve_entity  # type: ignore[method-assign]
    gateway._discussion_for_post = discussion_for_post  # type: ignore[method-assign]
    gateway._discussion_entity = resolve_discussion_entity  # type: ignore[method-assign]
    gateway._ensure_can_send = ensure_can_send  # type: ignore[method-assign]

    result = await gateway.preflight_channel_comments(
        account=Account(id=98, label="preflight", ownership_confirmed=True),
        channel_ref="@preflight_channel",
    )

    assert result.title == "Новости"
    assert result.channel_post_id == 777
    assert result.discussion_root_message_id == 778
    assert checked_entities == [discussion_entity]


async def test_channel_comment_preflight_allows_a_new_empty_channel(tmp_path) -> None:
    gateway = _channel_gateway(_settings(tmp_path, "empty-comment-preflight.db"))
    channel = SimpleNamespace(broadcast=True, title="Новый канал")

    class EmptyPreflightClient:
        async def iter_messages(self, entity: object, **kwargs: object):
            assert entity is channel
            assert kwargs == {"limit": 20}
            if False:
                yield None

    async def ensure_client(account_id: int) -> EmptyPreflightClient:
        assert account_id == 99
        return EmptyPreflightClient()

    async def resolve_entity(*args: object) -> object:
        del args
        return channel

    gateway._ensure_client = ensure_client  # type: ignore[method-assign]
    gateway._resolve_entity = resolve_entity  # type: ignore[method-assign]

    result = await gateway.preflight_channel_comments(
        account=Account(id=99, label="empty-channel", ownership_confirmed=True),
        channel_ref="@empty_channel",
    )

    assert result.title == "Новый канал"
    assert result.channel_post_id == 0
    assert result.discussion_root_message_id == 0


async def test_channel_comment_reaction_uses_the_linked_discussion_peer(
    tmp_path,
    monkeypatch,
) -> None:
    gateway = _channel_gateway(_settings(tmp_path, "comment-reaction.db"))
    channel = SimpleNamespace(broadcast=True)
    discussion = object()
    discussion_entity = object()

    class ReactionClient:
        def __init__(self) -> None:
            self.requests: list[object] = []

        async def __call__(self, request: object) -> object:
            self.requests.append(request)
            return True

        async def get_messages(self, entity: object, *, ids: int) -> object:
            del entity
            return SimpleNamespace(
                id=ids,
                reactions=SimpleNamespace(
                    results=[
                        SimpleNamespace(
                            reaction=SimpleNamespace(emoticon="🔥"),
                            chosen_order=0 if self.requests else None,
                            count=1,
                        )
                    ]
                ),
            )

    client = ReactionClient()

    async def ensure_client(account_id: int) -> ReactionClient:
        assert account_id == 97
        return client

    async def resolve_entity(*args: object) -> object:
        del args
        return channel

    async def discussion_for_post(*args: object) -> object:
        del args
        return discussion

    async def resolve_discussion_entity(*args: object) -> tuple[object, int]:
        assert args[-1] is discussion
        return discussion_entity, 701

    async def ensure_membership(*args: object, **kwargs: object) -> None:
        del args
        assert kwargs == {"join_if_needed": True}

    gateway._ensure_client = ensure_client  # type: ignore[method-assign]
    gateway._resolve_entity = resolve_entity  # type: ignore[method-assign]
    gateway._discussion_for_post = discussion_for_post  # type: ignore[method-assign]
    gateway._discussion_entity = resolve_discussion_entity  # type: ignore[method-assign]
    gateway._ensure_discussion_membership = ensure_membership  # type: ignore[method-assign]
    monkeypatch.setattr("telethon.utils.get_input_peer", lambda entity: ("peer", entity))

    await gateway.send_channel_comment_reaction(
        account=Account(id=97, label="comment-reactor", ownership_confirmed=True),
        channel_ref="@reaction_channel",
        channel_post_id=700,
        message_id=702,
        emoji="🔥",
    )

    assert len(client.requests) == 1
    request = client.requests[0]
    assert isinstance(request, functions.messages.SendReactionRequest)
    assert request.peer == ("peer", discussion_entity)
    assert request.msg_id == 702
    assert request.reaction == [types.ReactionEmoji(emoticon="🔥")]


async def test_reaction_uses_the_auto_join_route_when_enabled(tmp_path, monkeypatch) -> None:
    gateway = _channel_gateway(
        _settings(tmp_path, "reaction-auto-join.db").model_copy(update={"account_auto_join": True})
    )
    entity = object()
    joined: list[tuple[int, int]] = []

    class ReactionClient:
        def __init__(self) -> None:
            self.requests: list[object] = []

        async def __call__(self, request: object) -> object:
            self.requests.append(request)
            return True

        async def get_messages(self, entity: object, *, ids: int) -> object:
            del entity
            return SimpleNamespace(
                id=ids,
                reactions=SimpleNamespace(
                    results=[
                        SimpleNamespace(
                            reaction=SimpleNamespace(emoticon="🔥"),
                            chosen_order=0 if self.requests else None,
                            count=1,
                        )
                    ]
                ),
            )

    client = ReactionClient()

    async def ensure_client(account_id: int) -> ReactionClient:
        assert account_id == 96
        return client

    async def join_and_resolve(_client: object, account_id: int, target: Target) -> object:
        joined.append((account_id, int(target.id)))
        return entity

    gateway._ensure_client = ensure_client  # type: ignore[method-assign]
    gateway._join_and_resolve = join_and_resolve  # type: ignore[method-assign]
    monkeypatch.setattr("telethon.utils.get_input_peer", lambda value: ("peer", value))

    await gateway.send_reaction(
        account=Account(id=96, label="reactor", ownership_confirmed=True),
        target=Target(id=97, chat_ref="@reaction_auto_join", title="Reaction auto join"),
        message_id=703,
        emoji="🔥",
    )

    assert joined == [(96, 97)]
    assert len(client.requests) == 1
    assert isinstance(client.requests[0], functions.messages.SendReactionRequest)


async def test_reaction_is_retried_when_telegram_does_not_confirm_its_visibility(
    tmp_path,
    monkeypatch,
) -> None:
    gateway = _channel_gateway(
        _settings(tmp_path, "reaction-unconfirmed.db").model_copy(
            update={"account_delivery_verify_confirm_delay_seconds": 0}
        )
    )
    entity = object()

    class UnconfirmedReactionClient:
        def __init__(self) -> None:
            self.requests: list[object] = []

        async def __call__(self, request: object) -> object:
            self.requests.append(request)
            return True

        async def get_messages(self, resolved_entity: object, *, ids: int) -> object:
            del resolved_entity
            return SimpleNamespace(id=ids, reactions=SimpleNamespace(results=[]))

    client = UnconfirmedReactionClient()

    async def ensure_client(account_id: int) -> UnconfirmedReactionClient:
        assert account_id == 96
        return client

    async def resolve_entity(*args: object) -> object:
        del args
        return entity

    gateway._ensure_client = ensure_client  # type: ignore[method-assign]
    gateway._resolve_entity = resolve_entity  # type: ignore[method-assign]
    monkeypatch.setattr("telethon.utils.get_input_peer", lambda value: ("peer", value))

    with pytest.raises(TemporaryGatewayError) as raised:
        await gateway.send_reaction(
            account=Account(id=96, label="reactor", ownership_confirmed=True),
            target=Target(id=97, chat_ref="@reaction_check", title="Reaction check"),
            message_id=704,
            emoji="🔥",
        )

    assert raised.value.code == "reaction_delivery_unconfirmed"
    assert len(client.requests) == 1


async def test_reaction_uses_an_ordinary_fallback_only_after_telegram_rejects_the_choice(
    tmp_path,
) -> None:
    gateway = _gateway(_settings(tmp_path, "reaction-fallback.db"))
    attempts: list[str] = []

    async def send_and_verify(
        client: object,
        entity: object,
        message_id: int,
        emoji: str,
    ) -> None:
        del client, entity
        assert message_id == 705
        attempts.append(emoji)
        if emoji == "⚡":
            raise PermanentGatewayError("reaction: BAD_REQUEST", code="reaction_unavailable")

    gateway._send_and_verify_reaction = send_and_verify  # type: ignore[method-assign]

    actual = await gateway._send_reaction_with_fallback(object(), object(), 705, "⚡")

    assert actual == "👍"
    assert attempts == ["⚡", "👍"]


async def test_participant_scan_bootstrap_reads_only_the_current_newest_message(tmp_path) -> None:
    gateway = _channel_gateway(_settings(tmp_path, "participant-bootstrap.db"))
    client = ChannelPostScanClient()
    target_entity = SimpleNamespace(megagroup=True)

    async def ensure_client(account_id: int) -> ChannelPostScanClient:
        assert account_id == 95
        return client

    async def resolve_entity(
        resolved_client: object,
        account_id: int,
        chat_ref: str,
    ) -> object:
        assert resolved_client is client
        assert account_id == 95
        assert chat_ref == "@participant_bootstrap"
        return target_entity

    gateway._ensure_client = ensure_client  # type: ignore[method-assign]
    gateway._resolve_entity = resolve_entity  # type: ignore[method-assign]
    account = Account(id=95, label="participant-bootstrap", ownership_confirmed=True)
    target = Target(id=96, chat_ref="@participant_bootstrap", title="Participant bootstrap")

    scan = await gateway.scan_participant_messages(
        account=account,
        target=target,
        after_message_id=0,
        limit=100,
        bootstrap=True,
    )

    assert client.arguments == {"entity": target_entity, "limit": 1}
    assert [(item.message_id, item.sender_id) for item in scan.messages] == [(52, 8002)]


async def test_channel_comment_anchors_first_and_follow_up_replies(tmp_path) -> None:
    gateway = _channel_gateway(_settings(tmp_path, "channel-anchor.db"))
    client = object()
    channel = SimpleNamespace(broadcast=True)
    discussion_entity = types.InputPeerChannel(123456, 987654)
    sent_calls: list[dict[str, object]] = []

    async def ensure_client(account_id: int) -> object:
        assert account_id == 92
        return client

    async def resolve_entity(
        resolved_client: object,
        account_id: int,
        channel_ref: str,
    ) -> object:
        assert resolved_client is client
        assert account_id == 92
        assert channel_ref == "@comments_channel"
        return channel

    async def discussion_for_post(
        resolved_client: object,
        resolved_channel: object,
        post_id: int,
    ) -> object:
        assert resolved_client is client
        assert resolved_channel is channel
        assert post_id == 70
        return object()

    async def discussion_for_entity(
        resolved_client: object,
        discussion: object,
    ) -> tuple[object, int]:
        assert resolved_client is client
        assert discussion is not None
        return discussion_entity, 700

    async def send(
        resolved_client: object,
        entity: object,
        text: str,
        reply_to_message_id: int | None,
        idempotency_key: str,
        **kwargs: object,
    ) -> SentMessage:
        sent_calls.append(
            {
                "client": resolved_client,
                "entity": entity,
                "text": text,
                "reply_to_message_id": reply_to_message_id,
                "idempotency_key": idempotency_key,
                **kwargs,
            }
        )
        return SentMessage(message_id=800 + len(sent_calls))

    gateway._ensure_client = ensure_client  # type: ignore[method-assign]
    gateway._resolve_entity = resolve_entity  # type: ignore[method-assign]
    gateway._discussion_for_post = discussion_for_post  # type: ignore[method-assign]
    gateway._discussion_entity = discussion_for_entity  # type: ignore[method-assign]
    gateway._send = send  # type: ignore[method-assign]
    account = Account(id=92, label="comment-account", ownership_confirmed=True)

    first = await gateway.send_channel_comment(
        account=account,
        channel_ref="@comments_channel",
        channel_post_id=70,
        text="Первый комментарий",
        idempotency_key="comment:1",
    )
    reply = await gateway.send_channel_comment(
        account=account,
        channel_ref="@comments_channel",
        channel_post_id=70,
        text="Ответ",
        idempotency_key="comment:2",
        reply_to_message_id=first.message_id,
    )

    assert first.thread_root_message_id == 700
    assert reply.thread_root_message_id == 700
    assert first.discussion_peer_id == -1000000123456
    assert first.discussion_access_hash == 987654
    assert reply.discussion_peer_id == first.discussion_peer_id
    assert sent_calls[0]["reply_to_message_id"] == 700
    assert sent_calls[1]["reply_to_message_id"] == first.message_id
    assert sent_calls[0]["error_context"] == "channel_comment"


@pytest.mark.parametrize("outcome", ["joined", "join_throttled", "flood_wait", "disabled"])
async def test_broadcast_membership_preparation_preserves_join_limits(tmp_path, outcome) -> None:
    settings = _settings(tmp_path, "broadcast-prepare.db").model_copy(
        update={"account_auto_join": outcome != "disabled"}
    )
    gateway = _channel_gateway(settings)
    gateway._entity_cache = {}
    gateway._joined = set()
    entity = types.Channel(
        id=701,
        title="Broadcast target",
        photo=types.ChatPhotoEmpty(),
        date=utc_now(),
        broadcast=False,
        megagroup=True,
        access_hash=702,
    )

    class JoinClient(DiscussionMembershipClient):
        async def __call__(self, request):
            if outcome == "flood_wait" and isinstance(
                request, functions.channels.JoinChannelRequest
            ):
                self.requests.append(request)
                raise errors.FloodWaitError(None, capture=720)
            return await super().__call__(request)

    client = JoinClient()
    gateway._ensure_client = AsyncMock(return_value=client)
    gateway._resolve_entity = AsyncMock(return_value=entity)
    join_limit = AsyncMock()
    if outcome == "join_throttled":
        join_limit.side_effect = TemporaryGatewayError(
            "join throttled", retry_after=600, code="join_throttled"
        )
    gateway._enforce_join_limit = join_limit
    record_join = AsyncMock()
    gateway._account_service = SimpleNamespace(record_join=record_join)
    account = Account(id=91)
    target = Target(id=92, chat_ref="@broadcast_target")

    if outcome in {"joined", "disabled"}:
        changed = await gateway.prepare_broadcast_target(account=account, target=target)
        assert changed is (outcome == "joined")
        assert await gateway.prepare_broadcast_target(account=account, target=target) is False
    else:
        with pytest.raises(TemporaryGatewayError) as raised:
            await gateway.prepare_broadcast_target(account=account, target=target)
        assert raised.value.code == outcome
        if outcome == "flood_wait":
            assert raised.value.retry_after >= 720
        else:
            assert raised.value.retry_after == 600
        assert (account.id, target.chat_ref) not in gateway._joined

    if outcome == "disabled":
        gateway._ensure_client.assert_not_awaited()
        join_limit.assert_not_awaited()
        assert not client.requests
    else:
        join_limit.assert_awaited_once_with(account.id)
        expected = [functions.channels.GetParticipantRequest]
        if outcome != "join_throttled":
            expected.append(functions.channels.JoinChannelRequest)
        assert [type(request) for request in client.requests] == expected
    if outcome == "joined":
        record_join.assert_awaited_once_with(account.id)
    else:
        record_join.assert_not_awaited()


async def test_channel_comment_joins_linked_discussion_under_normal_limits(tmp_path) -> None:
    settings = _settings(tmp_path, "channel-discussion-join.db").model_copy(
        update={"account_auto_join": True}
    )
    gateway = _channel_gateway(settings)
    client = DiscussionMembershipClient()
    limit_checks: list[int] = []
    recorded_joins: list[int] = []

    async def enforce_join_limit(account_id: int) -> None:
        limit_checks.append(account_id)

    async def record_join(account_id: int) -> None:
        recorded_joins.append(account_id)

    gateway._enforce_join_limit = enforce_join_limit  # type: ignore[method-assign]
    gateway._account_service = SimpleNamespace(record_join=record_join)
    discussion = types.Channel(
        id=700,
        title="Linked discussion",
        photo=types.ChatPhotoEmpty(),
        date=utc_now(),
        broadcast=False,
        megagroup=True,
        access_hash=701,
    )

    joined = await gateway._ensure_discussion_membership(
        client,
        92,
        discussion,
        join_if_needed=True,
    )

    assert joined is True
    assert limit_checks == [92]
    assert recorded_joins == [92]
    assert [type(request) for request in client.requests] == [
        functions.channels.GetParticipantRequest,
        functions.channels.JoinChannelRequest,
    ]


async def test_channel_comment_preflight_never_joins_discussion(tmp_path) -> None:
    settings = _settings(tmp_path, "channel-discussion-preflight.db").model_copy(
        update={"account_auto_join": True}
    )
    gateway = _channel_gateway(settings)
    client = DiscussionMembershipClient()
    discussion = types.Channel(
        id=702,
        title="Linked discussion",
        photo=types.ChatPhotoEmpty(),
        date=utc_now(),
        broadcast=False,
        megagroup=True,
        access_hash=703,
    )

    joined = await gateway._ensure_discussion_membership(
        client,
        92,
        discussion,
        join_if_needed=False,
    )

    assert joined is False
    assert [type(request) for request in client.requests] == [
        functions.channels.GetParticipantRequest
    ]


async def test_channel_comment_rejects_guest_when_auto_join_is_disabled(tmp_path) -> None:
    gateway = _channel_gateway(_settings(tmp_path, "channel-discussion-disabled.db"))
    client = DiscussionMembershipClient()
    discussion = types.Channel(
        id=704,
        title="Linked discussion",
        photo=types.ChatPhotoEmpty(),
        date=utc_now(),
        broadcast=False,
        megagroup=True,
        access_hash=705,
    )

    with pytest.raises(PermanentGatewayError) as raised:
        await gateway._ensure_discussion_membership(
            client,
            92,
            discussion,
            join_if_needed=True,
        )

    assert raised.value.code == "target_not_joined"
    assert [type(request) for request in client.requests] == [
        functions.channels.GetParticipantRequest
    ]


async def test_delivery_verification_rejects_message_empty(tmp_path) -> None:
    gateway = _gateway(_settings(tmp_path, "delivery-empty.db"))

    with pytest.raises(PermanentGatewayError) as raised:
        await gateway._send(
            EmptyDeliveryClient(),
            types.InputPeerSelf(),
            "hello",
            321,
            "stable-reply-key",
        )

    assert raised.value.code == "post_deleted_by_moderation"


async def test_direct_delivery_requires_visible_outgoing_message(tmp_path) -> None:
    settings = _settings(tmp_path, "direct-confirm.db").model_copy(
        update={"account_delivery_verify_confirm_delay_seconds": 0}
    )
    gateway = _gateway(settings)
    client = SimpleNamespace(
        get_messages=AsyncMock(return_value=SimpleNamespace(id=777, out=False))
    )
    with pytest.raises(PermanentGatewayError) as raised:
        await gateway._verify_direct_delivery(client, types.InputPeerSelf(), 777)
    assert raised.value.code == "delivery_unconfirmed"
    assert client.get_messages.await_count == 2

    client.get_messages.return_value = SimpleNamespace(id=777, out=True)
    await gateway._verify_direct_delivery(client, types.InputPeerSelf(), 777)
    with pytest.raises(PermanentGatewayError) as mismatched:
        await gateway._verify_direct_delivery(
            client, types.InputPeerSelf(), 777, expected_text="prepared message"
        )
    assert mismatched.value.code == "delivery_unconfirmed"
    client.get_messages.return_value = SimpleNamespace(
        id=777, out=True, message="prepared message", media=object()
    )
    await gateway._verify_direct_delivery(
        client, types.InputPeerSelf(), 777,
        expected_text="prepared message", expect_media=True,
    )


async def test_invite_requires_confirmed_participant(tmp_path) -> None:
    gateway = _gateway(_settings(tmp_path, "invite-confirm.db"))
    destination = types.InputChannel(channel_id=100, access_hash=200)
    profile = types.User(id=300, access_hash=400)
    missing = AsyncMock(side_effect=errors.UserNotParticipantError(None))
    with pytest.raises(PermanentGatewayError) as raised:
        await gateway._verify_subscriber_invite(missing, destination, profile)
    assert raised.value.code == "invite_delivery_unconfirmed"
    assert missing.await_count == 2

    left = AsyncMock(
        return_value=SimpleNamespace(
            participant=types.ChannelParticipantLeft(peer=types.PeerUser(300))
        )
    )
    with pytest.raises(PermanentGatewayError) as left_result:
        await gateway._verify_subscriber_invite(left, destination, profile)
    assert left_result.value.code == "invite_delivery_unconfirmed"

    confirmed = AsyncMock(
        return_value=SimpleNamespace(
            participant=types.ChannelParticipant(user_id=300, date=utc_now())
        )
    )
    await gateway._verify_subscriber_invite(confirmed, destination, profile)
    request = confirmed.await_args.args[0]
    assert isinstance(request.participant, types.InputPeerUser)


async def test_delivery_verification_preserves_moderation_notice(tmp_path) -> None:
    gateway = _gateway(_settings(tmp_path, "delivery-notice.db"))

    with pytest.raises(PermanentGatewayError) as raised:
        await gateway._send(
            ModerationNoticeClient(),
            types.InputPeerSelf(),
            "hello",
            None,
            "stable-notice-key",
        )

    assert raised.value.code == "post_deleted_by_moderation"
    assert "подпишитесь" in raised.value.safe_message


@pytest.mark.parametrize(
    "rpc_error",
    [
        errors.ChannelPrivateError(None),
        errors.FloodWaitError(None, capture=720),
        errors.MessageIdInvalidError(None),
    ],
)
async def test_readback_error_after_acceptance_is_a_terminal_unknown(tmp_path, rpc_error):
    gateway = _gateway(_settings(tmp_path, "readback-unknown.db"))
    client = SimpleNamespace(get_messages=AsyncMock(side_effect=rpc_error))
    with pytest.raises(PermanentGatewayError) as raised:
        await gateway._verify_delivery(client, types.InputPeerSelf(), 777)
    assert raised.value.code == "delivery_unconfirmed"
    assert raised.value.external_message_id == 777
    assert raised.value.retryable is False
    assert isinstance(raised.value.__cause__, (PermanentGatewayError, TemporaryGatewayError))


async def test_invitation_readback_preserves_a_flood_wait_cause(tmp_path):
    gateway = _gateway(_settings(tmp_path, "invite-readback-flood.db"))
    client = AsyncMock(side_effect=errors.FloodWaitError(None, capture=720))
    with pytest.raises(PermanentGatewayError) as raised:
        await gateway._verify_subscriber_invite(
            client,
            types.InputChannel(channel_id=123, access_hash=124),
            types.User(id=125, access_hash=126),
        )
    assert raised.value.code == "invite_delivery_unconfirmed"
    assert isinstance(raised.value.__cause__, TemporaryGatewayError)
    assert raised.value.__cause__.code == "flood_wait"
    assert raised.value.__cause__.retry_after >= 720


async def test_unexpected_readback_record_does_not_prove_deletion(tmp_path):
    gateway = _gateway(_settings(tmp_path, "wrong-readback.db"))
    client = SimpleNamespace(get_messages=AsyncMock(return_value=SimpleNamespace(id=778)))
    with pytest.raises(PermanentGatewayError) as raised:
        await gateway._verify_delivery(client, types.InputPeerSelf(), 777)
    assert raised.value.code == "delivery_unconfirmed"
    assert raised.value.external_message_id == 777


@pytest.mark.parametrize("kind", ["text", "media", "contact", "album"])
@pytest.mark.parametrize("response", ["network_error", "missing_id", "duplicate_id"])
async def test_ambiguous_send_response_never_becomes_a_retry_or_success(
    tmp_path, monkeypatch, kind, response
):
    from telethon import utils

    from proxima_traffic.content import new_stored_contact

    gateway = _gateway(_settings(tmp_path, "ambiguous-send.db"))
    requests = []

    async def request_call(request):
        if isinstance(request, functions.messages.UploadMediaRequest):
            return object()
        requests.append(request)
        if response == "missing_id":
            return SimpleNamespace(updates=[])
        if response == "duplicate_id":
            raise errors.RandomIdDuplicateError(None)
        raise OSError("send response lost")

    client = AsyncMock(side_effect=request_call)
    monkeypatch.setattr(
        gateway,
        "_prepare_uploaded_media",
        AsyncMock(
            return_value=types.InputMediaPhoto(
                id=types.InputPhoto(id=1, access_hash=1, file_reference=b"ref")
            )
        ),
    )
    monkeypatch.setattr(
        utils,
        "get_input_media",
        lambda _: types.InputMediaPhoto(
            id=types.InputPhoto(id=1, access_hash=1, file_reference=b"ref")
        ),
    )
    with pytest.raises(PermanentGatewayError) as raised:
        if kind == "text":
            await gateway._send(client, types.InputPeerSelf(), "Test", None, "text-key")
        elif kind == "media":
            await gateway._send_media(
                client,
                types.InputPeerSelf(),
                "Test",
                None,
                "media-key",
                html_text=None,
                media_path="test.jpg",
                media_kind="photo",
            )
        elif kind == "contact":
            await gateway._send_contact(
                client,
                types.InputPeerSelf(),
                new_stored_contact(phone_number="+15550001111", first_name="Test"),
                None,
                "contact-key",
            )
        else:
            await gateway._send_album(
                client,
                types.InputPeerSelf(),
                "Test",
                None,
                "album-key",
                html_text=None,
                media_items=[("one.jpg", "photo"), ("two.jpg", "photo")],
            )
    assert raised.value.code == "delivery_unconfirmed"
    assert len(requests) == 1


async def test_membership_gate_joins_button_channels_and_clicks_verify_once(tmp_path) -> None:
    gateway = _channel_gateway(_settings(tmp_path, "membership-gate.db"))
    gate_message = SimpleNamespace(
        id=778,
        message="Чтобы писать в чате, подпишитесь на канал и нажмите Проверить.",
        sender=SimpleNamespace(bot=True),
        reply_markup=types.ReplyInlineMarkup(
            rows=[
                types.KeyboardButtonRow(
                    buttons=[
                        types.KeyboardButtonUrl("Канал", "https://t.me/required_news"),
                        types.KeyboardButtonCallback("Проверить", b"membership-check"),
                    ]
                )
            ]
        ),
    )
    client = MembershipGateClient(gate_message)
    target_entity = types.InputPeerSelf()
    channel_entity = types.Channel(
        123,
        "Required news",
        types.ChatPhotoEmpty(),
        None,
        access_hash=456,
        username="required_news",
    )
    joined_accounts: list[int] = []

    async def ensure_client(account_id: int) -> MembershipGateClient:
        assert account_id == 93
        return client

    async def resolve_entity(
        resolved_client: object,
        account_id: int,
        chat_ref: str,
    ) -> object:
        assert resolved_client is client
        assert account_id == 93
        return target_entity if chat_ref == "@target_chat" else channel_entity

    async def enforce_join_limit(account_id: int) -> None:
        assert account_id == 93

    async def record_join(account_id: int) -> None:
        joined_accounts.append(account_id)

    gateway._ensure_client = ensure_client  # type: ignore[method-assign]
    gateway._resolve_entity = resolve_entity  # type: ignore[method-assign]
    gateway._enforce_join_limit = enforce_join_limit  # type: ignore[method-assign]
    gateway._account_service = SimpleNamespace(record_join=record_join)
    result = await gateway.recover_membership_gate(
        account=Account(id=93, label="gate-account", ownership_confirmed=True),
        target=Target(id=94, chat_ref="@target_chat", title="Gate target"),
        deleted_message_id=777,
    )

    assert result.detected is True
    assert result.recovered is True
    assert result.joined_channel_refs == ("@required_news",)
    assert result.verification_callback_count == 1
    assert joined_accounts == [93]
    assert any(
        isinstance(request, functions.channels.JoinChannelRequest) for request in client.requests
    )
    assert any(
        isinstance(request, functions.messages.GetBotCallbackAnswerRequest)
        for request in client.requests
    )


async def test_membership_gate_joins_admin_bot_text_links_and_confirms(tmp_path) -> None:
    gateway = _channel_gateway(_settings(tmp_path, "membership-gate-text-links.db"))
    gate_message = SimpleNamespace(
        id=778,
        message=(
            "Чтобы писать в чате, подпишитесь на каналы https://t.me/required_news и "
            "@required_extra, затем нажмите «Я подписался»."
        ),
        sender=SimpleNamespace(bot=True),
        reply_markup=types.ReplyInlineMarkup(
            rows=[
                types.KeyboardButtonRow(
                    buttons=[types.KeyboardButtonCallback("Я подписался", b"membership-check")]
                )
            ]
        ),
    )
    client = MembershipGateClient(gate_message)
    target_entity = types.InputPeerSelf()
    channel_entities = {
        "@required_news": types.Channel(
            123,
            "Required news",
            types.ChatPhotoEmpty(),
            None,
            access_hash=456,
            username="required_news",
        ),
        "@required_extra": types.Channel(
            124,
            "Required extra",
            types.ChatPhotoEmpty(),
            None,
            access_hash=457,
            username="required_extra",
        ),
    }
    joined_accounts: list[int] = []

    async def ensure_client(account_id: int) -> MembershipGateClient:
        assert account_id == 93
        return client

    async def resolve_entity(
        resolved_client: object,
        account_id: int,
        chat_ref: str,
    ) -> object:
        assert resolved_client is client
        assert account_id == 93
        return target_entity if chat_ref == "@target_chat" else channel_entities[chat_ref]

    async def enforce_join_limit(account_id: int) -> None:
        assert account_id == 93

    async def record_join(account_id: int) -> None:
        joined_accounts.append(account_id)

    gateway._ensure_client = ensure_client  # type: ignore[method-assign]
    gateway._resolve_entity = resolve_entity  # type: ignore[method-assign]
    gateway._enforce_join_limit = enforce_join_limit  # type: ignore[method-assign]
    gateway._account_service = SimpleNamespace(record_join=record_join)
    result = await gateway.recover_membership_gate(
        account=Account(id=93, label="gate-account", ownership_confirmed=True),
        target=Target(id=94, chat_ref="@target_chat", title="Gate target"),
        deleted_message_id=777,
    )

    assert result.detected is True
    assert result.recovered is True
    assert result.joined_channel_refs == ("@required_news", "@required_extra")
    assert result.verification_callback_count == 1
    assert joined_accounts == [93, 93]
    assert (
        sum(
            isinstance(request, functions.channels.JoinChannelRequest)
            for request in client.requests
        )
        == 2
    )
    assert any(
        isinstance(request, functions.messages.GetBotCallbackAnswerRequest)
        for request in client.requests
    )


async def test_membership_gate_ignores_non_bot_and_mismatched_bot_replies(tmp_path) -> None:
    gateway = _channel_gateway(_settings(tmp_path, "membership-gate-source.db"))
    markup = types.ReplyInlineMarkup(
        rows=[
            types.KeyboardButtonRow(
                buttons=[types.KeyboardButtonUrl("Канал", "https://t.me/required_news")]
            )
        ]
    )
    messages = [
        SimpleNamespace(
            id=778,
            message="Чтобы писать в чате, подпишитесь на канал.",
            sender=SimpleNamespace(bot=False),
            reply_markup=markup,
        ),
        SimpleNamespace(
            id=779,
            message="Чтобы писать в чате, подпишитесь на канал.",
            sender=SimpleNamespace(bot=True),
            reply_to=SimpleNamespace(reply_to_msg_id=123),
            reply_markup=markup,
        ),
    ]

    message, gate = await gateway._find_membership_gate(  # noqa: SLF001 - safety policy test
        object(),
        types.InputPeerSelf(),
        messages,
        after_message_id=777,
    )

    assert message is None
    assert gate is None


async def test_membership_gate_ignores_a_bot_that_is_not_a_chat_admin(tmp_path) -> None:
    gateway = _channel_gateway(_settings(tmp_path, "membership-gate-non-admin.db"))
    entity = types.Channel(
        551,
        "Target chat",
        types.ChatPhotoEmpty(),
        None,
        megagroup=True,
        access_hash=552,
    )
    message = SimpleNamespace(
        id=778,
        message="Чтобы писать в чате, подпишитесь на канал.",
        sender=types.User(553, bot=True, access_hash=554),
        reply_markup=types.ReplyInlineMarkup(
            rows=[
                types.KeyboardButtonRow(
                    buttons=[types.KeyboardButtonUrl("Канал", "https://t.me/required_news")]
                )
            ]
        ),
    )

    class NonAdminClient:
        async def __call__(self, request: object) -> object:
            assert isinstance(request, functions.channels.GetParticipantRequest)
            return SimpleNamespace(participant=types.ChannelParticipant(553, None))

    found_message, gate = await gateway._find_membership_gate(  # noqa: SLF001 - policy test
        NonAdminClient(),
        entity,
        [message],
        after_message_id=777,
    )

    assert found_message is None
    assert gate is None


async def test_membership_gate_prefers_the_admin_bot_reply_to_the_removed_post(tmp_path) -> None:
    gateway = _channel_gateway(_settings(tmp_path, "membership-gate-priority.db"))
    markup = types.ReplyInlineMarkup(
        rows=[
            types.KeyboardButtonRow(
                buttons=[types.KeyboardButtonUrl("Канал", "https://t.me/required_news")]
            )
        ]
    )
    messages = [
        SimpleNamespace(
            id=778,
            message="Подпишитесь на канал, чтобы писать.",
            sender=SimpleNamespace(bot=True),
            reply_markup=markup,
        ),
        SimpleNamespace(
            id=779,
            message="Подпишитесь на канал, чтобы писать.",
            sender=SimpleNamespace(bot=True),
            reply_to=SimpleNamespace(reply_to_msg_id=777),
            reply_markup=markup,
        ),
    ]

    message, gate = await gateway._find_membership_gate(  # noqa: SLF001 - priority policy test
        object(),
        types.InputPeerSelf(),
        messages,
        after_message_id=777,
    )

    assert message is messages[1]
    assert gate is not None and gate.channel_refs == ("@required_news",)


async def test_delayed_verification_prioritizes_removed_post_over_later_chat_ban(tmp_path) -> None:
    gateway = _channel_gateway(_settings(tmp_path, "delayed-deletion-wins.db"))
    client = ModerationNoticeClient()
    entity = types.InputPeerSelf()
    permission_checked = False

    async def ensure_client(account_id: int) -> ModerationNoticeClient:
        assert account_id == 93
        return client

    async def resolve_entity(
        resolved_client: object,
        account_id: int,
        target: Target,
    ) -> object:
        assert resolved_client is client
        assert account_id == 93
        assert target.chat_ref == "@delayed_delete"
        return entity

    def ensure_can_send(resolved_entity: object) -> None:
        nonlocal permission_checked
        assert resolved_entity is entity
        permission_checked = True
        raise PermanentGatewayError(
            "account was removed from the chat",
            code="account_banned_in_chat",
        )

    gateway._ensure_client = ensure_client  # type: ignore[method-assign]
    gateway._resolve_preflight_entity = resolve_entity  # type: ignore[method-assign]
    gateway._ensure_can_send = ensure_can_send  # type: ignore[method-assign]
    account = Account(id=93, label="delayed-delete", ownership_confirmed=True)
    target = Target(id=94, chat_ref="@delayed_delete", title="Delayed delete")

    with pytest.raises(PermanentGatewayError) as raised:
        await gateway.verify_sent_message(
            account=account,
            target=target,
            message_id=777,
        )

    assert raised.value.code == "post_deleted_by_moderation"
    assert permission_checked is False


@pytest.mark.parametrize(
    ("responses", "expected_code"),
    [
        ([None, None], "comment_missing"),
        ([
            types.MessageEmpty(id=101, peer_id=types.PeerChannel(123)),
            types.MessageEmpty(id=101, peer_id=types.PeerChannel(123)),
        ], "comment_missing"),
        ([None, SimpleNamespace(id=101)], None),
        ([SimpleNamespace(id=101)], None),
        ([OSError("network failure")], "network_error"),
        ([errors.ChannelPrivateError(None)], "account_chat_access_lost"),
        ([errors.MessageIdInvalidError(None)], "delivery_unconfirmed"),
        ([SimpleNamespace(id=999)], "delivery_unconfirmed"),
    ],
)
async def test_comment_observation_distinguishes_absence_from_unavailable_reads(
    tmp_path, responses, expected_code
) -> None:
    settings = _settings(tmp_path, "comment-observe.db").model_copy(update={
        "account_delivery_verify_enabled": False,
        "account_delivery_verify_confirm_delay_seconds": 0,
    })
    gateway = _channel_gateway(settings)
    peer = types.InputPeerChannel(123, 456)
    client = SimpleNamespace(
        get_entity=AsyncMock(return_value=peer),
        get_messages=AsyncMock(side_effect=responses),
    )
    gateway._ensure_client = AsyncMock(return_value=client)
    gateway._resolve_entity = AsyncMock(side_effect=AssertionError("must use original peer"))
    gateway._ensure_discussion_membership = AsyncMock(
        side_effect=AssertionError("read-only monitoring must never join")
    )
    gateway._ensure_can_send = lambda entity: pytest.fail("a read needs no send permission")
    arguments = {
        "account": Account(id=1, label="observer", ownership_confirmed=True),
        "channel_ref": "@a_channel_that_now_has_another_discussion",
        "channel_post_id": 100,
        "message_id": 101,
        "discussion_peer_id": -1000000000123,
        "discussion_access_hash": 456,
    }
    if expected_code is None:
        await gateway.verify_channel_comment(**arguments)
    else:
        with pytest.raises((PermanentGatewayError, TemporaryGatewayError)) as caught:
            await gateway.verify_channel_comment(**arguments)
        assert caught.value.code == expected_code
    assert client.get_entity.await_args.args == (peer,)
    assert client.get_messages.await_count == len(responses)
    gateway._ensure_discussion_membership.assert_not_awaited()
    gateway._resolve_entity.assert_not_awaited()


@pytest.mark.parametrize("missing", ["discussion_peer_id", "discussion_access_hash"])
async def test_comment_observation_with_missing_peer_metadata_is_unavailable(
    tmp_path, missing
) -> None:
    gateway = _channel_gateway(_settings(tmp_path, "missing-comment-peer.db"))
    gateway._ensure_client = AsyncMock(side_effect=AssertionError("insufficient context"))
    arguments = {
        "account": Account(id=1, label="observer", ownership_confirmed=True),
        "channel_ref": "@original_channel",
        "channel_post_id": 100,
        "message_id": 101,
        "discussion_peer_id": -1000000000123,
        "discussion_access_hash": 456,
    }
    arguments[missing] = None
    with pytest.raises(PermanentGatewayError) as caught:
        await gateway.verify_channel_comment(**arguments)
    assert caught.value.code == "comment_verification_unavailable"
    gateway._ensure_client.assert_not_awaited()


def test_message_random_id_is_stable_and_key_specific(tmp_path) -> None:
    gateway = _gateway(_settings(tmp_path, "random-id.db"))

    first = gateway._message_random_id("launch:target:primary")
    assert first == gateway._message_random_id("launch:target:primary")
    assert first != gateway._message_random_id("launch:target:reply")


async def test_required_proxy_outage_is_retryable(tmp_path) -> None:
    class MissingProxyService:
        async def require_account_route(self, account_id: int) -> object:
            assert account_id == 12
            raise ProxyRouteUnavailable("proxy is being rotated")

    gateway = _gateway(_settings(tmp_path, "proxy-outage.db"))
    gateway._settings.account_require_proxy = True
    gateway._proxy_service = MissingProxyService()

    with pytest.raises(TemporaryGatewayError) as raised:
        await gateway._resolve_proxy(12)

    assert raised.value.code == "proxy_unavailable"
    assert raised.value.retry_after == 60


async def test_cached_client_rechecks_its_proxy_before_reuse_when_due(tmp_path) -> None:
    class CachedClient:
        def is_connected(self) -> bool:
            return True

    class RouteCheckService:
        def __init__(self) -> None:
            self.calls: list[tuple[int, float]] = []

        async def account_route_check_due(self, account_id: int, *, max_age_seconds: float) -> bool:
            self.calls.append((account_id, max_age_seconds))
            return True

    gateway = _gateway(_settings(tmp_path, "cached-proxy-check.db"))
    gateway._clients = {12: CachedClient()}
    gateway._client_generations = {12: 4}
    route_service = RouteCheckService()
    gateway._proxy_service = route_service
    recovered: list[int] = []

    async def account_generation(account_id: int) -> int:
        assert account_id == 12
        return 4

    async def resolve_proxy(account_id: int) -> object:
        recovered.append(account_id)
        return object()

    gateway._account_connection_generation = account_generation  # type: ignore[method-assign]
    gateway._resolve_proxy = resolve_proxy  # type: ignore[method-assign]

    client = await gateway._ensure_client(12)

    assert client is gateway._clients[12]
    assert recovered == [12]
    assert route_service.calls == [(12, gateway._settings.proxy_health_recheck_seconds)]


async def test_account_operations_share_gateway_client_and_lock(tmp_path) -> None:
    settings = _settings(tmp_path, "shared-account-client.db")
    database = Database(settings.database_url)
    await database.create_schema()
    async with database.session_factory() as session:
        session.add(Account(id=7, label="shared-account", ownership_confirmed=True))
        await session.commit()
    proxy_service = ProxyService(database.session_factory, settings)
    account_service = AccountService(database.session_factory, settings, proxy_service)
    gateway = TelethonGateway(
        database.session_factory,
        settings,
        account_service=account_service,
        proxy_service=proxy_service,
    )
    shared_client = SimpleNamespace()

    async def get_me():
        return SimpleNamespace(id=7001)

    shared_client.get_me = get_me

    async def ensure_client(account_id: int):
        assert account_id == 7
        return shared_client

    gateway._ensure_client = ensure_client  # type: ignore[method-assign]
    first_started = asyncio.Event()
    release_first = asyncio.Event()
    second_started = asyncio.Event()
    observed_clients: list[object] = []

    async def first_operation(client: object) -> str:
        observed_clients.append(client)
        first_started.set()
        await release_first.wait()
        return "first"

    async def second_operation(client: object) -> str:
        observed_clients.append(client)
        second_started.set()
        return "second"

    first_task = asyncio.create_task(
        account_service._run_account_operation(7, first_operation)  # type: ignore[attr-defined]
    )
    await first_started.wait()
    second_task = asyncio.create_task(gateway.run_account_operation(7, second_operation))
    await asyncio.sleep(0)
    assert second_started.is_set() is False
    release_first.set()
    first_result, second_result = await asyncio.gather(first_task, second_task)

    assert first_result[1] == "first"
    assert second_result[1] == "second"
    assert observed_clients == [shared_client, shared_client]
    await database.dispose()


@pytest.mark.parametrize("cached", [False, True])
@pytest.mark.parametrize("fails", [False, True])
async def test_spambot_check_preserves_only_preexisting_healthy_clients(
    tmp_path, cached, fails
) -> None:
    class Conversation:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args: object) -> None:
            del args

        async def send_message(self, text: str) -> None:
            assert text == "/start"

        async def get_response(self):
            if fails:
                raise TimeoutError("test response timeout")
            return SimpleNamespace(
                raw_text="Good news! No limits are currently applied to your account.",
                reply_markup=None,
                entities=None,
            )

    class Client:
        def __init__(self) -> None:
            self.disconnected = False

        def conversation(self, *args: object, **kwargs: object) -> Conversation:
            del args, kwargs
            return Conversation()

        async def disconnect(self) -> None:
            self.disconnected = True

    settings = _settings(tmp_path, "spambot-disconnect.db")
    database = Database(settings.database_url)
    await database.create_schema()
    async with database.session_factory() as session:
        account = Account(label="spambot-disconnect", ownership_confirmed=True)
        session.add(account)
        await session.commit()
        account_id = int(account.id)
    gateway = TelethonGateway(database.session_factory, settings)
    client = Client()
    if cached:
        gateway._clients[account_id] = client
        gateway._entity_cache[(account_id, "@chat")] = object()
        gateway._joined.add((account_id, "@chat"))

    async def ensure_client(checked_account_id: int) -> Client:
        assert checked_account_id == account_id
        gateway._clients[account_id] = client
        return client

    gateway._ensure_client = ensure_client  # type: ignore[method-assign]

    if fails:
        with pytest.raises(TemporaryGatewayError) as error:
            await gateway.check_spambot_status(account=account)
        assert error.value.code == "spambot_unavailable"
    else:
        result = await gateway.check_spambot_status(account=account)
        assert result.status.value == "free"
    kept = cached and not fails
    assert client.disconnected is not kept
    assert (account_id in gateway._clients) is kept
    if kept:
        assert (account_id, "@chat") in gateway._entity_cache
        assert (account_id, "@chat") in gateway._joined
        await gateway.close()
    await database.dispose()


async def test_gateway_reconnects_when_another_process_changes_the_proxy_route(
    tmp_path,
) -> None:
    class ConnectedClient:
        def __init__(self) -> None:
            self.disconnected = False

        def is_connected(self) -> bool:
            return not self.disconnected

        async def disconnect(self) -> None:
            self.disconnected = True

    settings = _settings(tmp_path, "proxy-generation.db")
    database = Database(settings.database_url)
    await database.create_schema()
    try:
        async with database.session_factory() as session:
            account = Account(label="proxy-generation", ownership_confirmed=True)
            session.add(account)
            await session.commit()
            await session.refresh(account)
        assert account.id is not None
        gateway = TelethonGateway(database.session_factory, settings)
        old_client = ConnectedClient()
        new_client = ConnectedClient()
        gateway._clients[account.id] = old_client
        gateway._client_generations[account.id] = 0

        async def build_client(account_id: int) -> ConnectedClient:
            assert account_id == account.id
            return new_client

        gateway._build_client = build_client  # type: ignore[method-assign]
        async with database.session_factory() as session:
            stored = await session.get(Account, account.id)
            assert stored is not None
            stored.connection_generation = 1
            await session.commit()

        resolved = await gateway._ensure_client(account.id)

        assert resolved is new_client
        assert old_client.disconnected is True
        assert gateway._client_generations[account.id] == 1
    finally:
        await database.dispose()


async def test_client_connect_rpc_failure_is_normalized_and_client_is_closed(
    tmp_path, monkeypatch
) -> None:
    import telethon

    class AccountServiceStub:
        @staticmethod
        async def load_session(account_id: int):
            assert account_id == 77
            return SimpleNamespace(session_string="", api_id=12345, api_hash="hash")

    class FailingClient:
        def __init__(self, *args: object, **kwargs: object) -> None:
            del args, kwargs
            self.disconnected = False

        async def connect(self) -> None:
            raise errors.AuthKeyUnregisteredError(None)

        async def disconnect(self) -> None:
            self.disconnected = True

    created: list[FailingClient] = []

    def client_factory(*args: object, **kwargs: object) -> FailingClient:
        client = FailingClient(*args, **kwargs)
        created.append(client)
        return client

    monkeypatch.setattr(telethon, "TelegramClient", client_factory)
    gateway = _gateway(_settings(tmp_path, "connect-normalized.db"))
    gateway._account_service = AccountServiceStub()

    async def no_proxy(account_id: int):
        assert account_id == 77
        return None

    gateway._resolve_proxy = no_proxy  # type: ignore[method-assign]

    with pytest.raises(PermanentGatewayError) as raised:
        await gateway._build_client(77)

    assert raised.value.code == "account_dead"
    assert created and created[0].disconnected is True


async def test_corrupted_stored_session_is_not_a_confirmed_telegram_revocation(tmp_path) -> None:
    from proxima_traffic.accounts import AccountImportError

    class AccountServiceStub:
        @staticmethod
        async def load_session(account_id: int):
            assert account_id == 78
            raise AccountImportError("cipher key mismatch")

    gateway = _gateway(_settings(tmp_path, "corrupted-session.db"))
    gateway._account_service = AccountServiceStub()

    with pytest.raises(PermanentGatewayError) as raised:
        await gateway._build_client(78)

    assert raised.value.code == "session_material_invalid"
    assert "импортируйте её заново" in str(raised.value)


def test_sent_message_receipt_ignores_unrelated_updates() -> None:
    unrelated = SimpleNamespace(message=SimpleNamespace(id=9999, out=True))
    result = SimpleNamespace(updates=[unrelated, types.UpdateMessageID(id=8000, random_id=123)])
    assert TelethonGateway._sent_message_id(result, 123) == 8000
    assert TelethonGateway._sent_message_id(result, 456) is None
    assert TelethonGateway._sent_message_ids(result, {123, 456}) == [8000]
    assert TelethonGateway._sent_message_ids(SimpleNamespace(id=9999), {123, 456}) == []


@pytest.mark.parametrize(
    "complete_receipt,missing_ids,expected_code",
    [
        (True, set(), None),
        (False, set(), "delivery_unconfirmed"),
        (True, {8000}, "album_partial_missing"),
        (True, {8000, 8001}, "post_deleted_by_moderation"),
        (True, set(), "cancelled_before_send"),
    ],
)
async def test_album_uploads_media_before_send_multi_media(
    tmp_path, monkeypatch, complete_receipt, missing_ids, expected_code
) -> None:
    from telethon import utils

    gateway = _gateway(_settings(tmp_path, "album-upload.db"))

    class AlbumClient:
        def __init__(self) -> None:
            self.upload_requests: list[object] = []
            self.send_request = None
            self.uploaded_results: list[object] = []

        async def upload_file(self, path: str):
            return types.InputFile(
                id=len(self.uploaded_results) + 1,
                parts=1,
                name=path,
                md5_checksum="",
            )

        async def __call__(self, request: object):
            if isinstance(request, functions.messages.UploadMediaRequest):
                assert isinstance(request.media, types.InputMediaUploadedPhoto)
                result = object()
                self.upload_requests.append(request)
                self.uploaded_results.append(result)
                return result
            assert isinstance(request, functions.messages.SendMultiMediaRequest)
            self.send_request = request
            return SimpleNamespace(
                updates=[
                    types.UpdateMessageID(id=8000 + index, random_id=item.random_id)
                    for index, item in enumerate(request.multi_media)
                    if complete_receipt or index == 0
                ]
                + [SimpleNamespace(message=SimpleNamespace(id=9999, out=True))]
            )

        async def get_messages(self, entity: object, *, ids: int):
            del entity
            if ids in missing_ids:
                return None
            return SimpleNamespace(id=ids)

    client = AlbumClient()

    def finalize_media(uploaded_result: object):
        index = client.uploaded_results.index(uploaded_result) + 1
        return types.InputMediaPhoto(
            id=types.InputPhoto(id=index, access_hash=index, file_reference=b"ref")
        )

    monkeypatch.setattr(utils, "get_input_media", finalize_media)

    async def before_send():
        assert len(client.upload_requests) == 2
        assert client.send_request is None
        if expected_code == "cancelled_before_send":
            from proxima_traffic.services import RunCancelled

            raise RunCancelled("Stopped before RPC")

    async def send_album():
        return await gateway._send_album(
            client,
            types.InputPeerSelf(),
            "album caption",
            None,
            "album-idempotency",
            html_text=None,
            media_items=[("one.jpg", "photo"), ("two.jpg", "photo")],
            before_send=before_send,
        )

    if expected_code is None:
        sent = await send_album()
        assert sent.message_id == 8001
        assert sent.message_ids == (8000, 8001)
    else:
        with pytest.raises(PermanentGatewayError) as raised:
            await send_album()
        assert raised.value.code == expected_code
        if not complete_receipt:
            assert raised.value.external_message_id == 8000
        elif missing_ids:
            assert raised.value.external_message_ids == (8000, 8001)

    assert len(client.upload_requests) == 2
    if expected_code == "cancelled_before_send":
        assert client.send_request is None
        return
    assert isinstance(client.send_request, functions.messages.SendMultiMediaRequest)
    assert all(
        isinstance(item.media, types.InputMediaPhoto) for item in client.send_request.multi_media
    )


async def test_uncertain_album_never_adopts_an_unrelated_caption_match(
    tmp_path,
    monkeypatch,
) -> None:
    from telethon import utils

    gateway = _gateway(_settings(tmp_path, "album-uncertain.db"))

    class AlbumClient:
        async def upload_file(self, path: str):
            return types.InputFile(id=1, parts=1, name=path, md5_checksum="")

        async def __call__(self, request: object):
            if isinstance(request, functions.messages.UploadMediaRequest):
                return object()
            assert isinstance(request, functions.messages.SendMultiMediaRequest)
            raise errors.RandomIdDuplicateError(None)

        async def iter_messages(self, entity: object, *, limit: int):
            del entity, limit
            yield SimpleNamespace(
                id=999,
                message="same caption",
                reply_to=None,
                date=utc_now(),
                out=True,
            )

    monkeypatch.setattr(
        utils,
        "get_input_media",
        lambda _: types.InputMediaPhoto(
            id=types.InputPhoto(id=1, access_hash=1, file_reference=b"ref")
        ),
    )
    with pytest.raises(PermanentGatewayError) as raised:
        await gateway._send_album(
            AlbumClient(),
            types.InputPeerSelf(),
            "same caption",
            None,
            "album-uncertain",
            html_text=None,
            media_items=[("one.jpg", "photo"), ("two.jpg", "photo")],
        )

    assert raised.value.code == "delivery_unconfirmed"


async def test_account_unauthorized_error_auto_disables_account(tmp_path) -> None:
    app = create_app(
        settings=_settings(tmp_path, "account-disabled.db"),
        gateway=AccountUnauthorizedGateway(),
    )
    await app.state.database.create_schema()
    campaign_id, account_id = await _create_campaign_with_authorized_account(app)

    await app.state.run_queue.enqueue(campaign_id, "account-unauthorized-001")
    result = await app.state.queue_worker.process_next()
    assert result is not None
    assert result.status.value == "failed"
    assert result.error_code == "account_unauthorized"

    async with app.state.database.session_factory() as session:
        account = await session.get(Account, account_id)
        assert account is not None
        assert account.status == AccountStatus.DISABLED
        assert account.authorized is False
        assert account.last_error is not None

    await app.state.database.dispose()


async def test_chat_ban_is_saved_on_target_without_disabling_account(tmp_path) -> None:
    app = create_app(
        settings=_settings(tmp_path, "chat-ban.db"),
        gateway=AccountBannedInChatGateway(),
    )
    await app.state.database.create_schema()
    campaign_id, account_id = await _create_campaign_with_authorized_account(app)

    await app.state.run_queue.enqueue(campaign_id, "chat-ban-001")
    result = await app.state.queue_worker.process_next()
    assert result is not None
    assert result.status.value == "failed"
    assert result.error_code == "account_banned_in_chat"

    async with app.state.database.session_factory() as session:
        account = await session.get(Account, account_id)
        target = await session.scalar(select(Target).where(Target.chat_ref == "@safety_target"))
        assert account is not None
        assert account.status == AccountStatus.ACTIVE
        assert target is not None
        assert target.last_error_code == "account_banned_in_chat"
        assert target.last_error_account_id == account_id
        assert target.last_checked_at is not None

    await app.state.database.dispose()


def test_live_sender_requires_complete_imported_session() -> None:
    account = Account(
        label="incomplete-session",
        status=AccountStatus.ACTIVE,
        ownership_confirmed=True,
        authorized=True,
        session_encrypted="encrypted-session",
    )
    with pytest.raises(ConflictError, match="API credentials"):
        CampaignRunner._validate_sender(account, require_live_session=True)


async def test_persisted_write_restriction_is_not_relabelled_as_chat_ban(tmp_path) -> None:
    settings = _settings(tmp_path, "preserve-write-restriction.db")
    database = Database(settings.database_url)
    await database.create_schema()
    gateway = TelethonGateway(database.session_factory, settings)
    try:
        async with database.session_factory() as session:
            account = Account(label="restricted-route-account")
            target = Target(chat_ref="@restricted_route", title="Restricted route")
            session.add_all([account, target])
            await session.flush()
            session.add(
                TargetAccountState(
                    account_id=account.id,
                    target_id=target.id,
                    send_blocked=True,
                    blocked_reason="account_send_forbidden",
                )
            )
            await session.commit()
            account_id = int(account.id)
            target_id = int(target.id)

        with pytest.raises(PermanentGatewayError) as error:
            await gateway._respect_known_chat_timer(account_id, target_id)  # noqa: SLF001
        assert error.value.code == "account_send_forbidden"
    finally:
        await gateway.close()
        await database.dispose()


async def _create_campaign_with_authorized_account(app) -> tuple[int, int]:
    async with app.state.database.session_factory() as session:
        primary = Account(
            label="safety-primary",
            telegram_user_id=1701,
            ownership_confirmed=True,
            authorized=True,
        )
        reply = Account(
            label="safety-reply",
            telegram_user_id=1702,
            ownership_confirmed=True,
        )
        target = Target(
            chat_ref="@safety_target",
            title="Safety target",
            approved_by_operator=True,
            approved_at=utc_now(),
        )
        session.add_all([primary, reply, target])
        await session.flush()
        campaign = Campaign(
            name="safety-campaign",
            primary_account_id=primary.id,
            reply_account_id=reply.id,
            target_id=target.id,
            primary_text="First",
            reply_text="Reply",
            reply_delay_seconds=0,
        )
        session.add(campaign)
        await session.commit()
        return campaign.id, primary.id
