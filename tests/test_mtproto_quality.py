import base64

import pytest

from proxima_traffic.models import ProxyEndpoint, ProxyProtocol, ProxyStatus
from proxima_traffic.mtproto_secret import decode_mtproxy_secret
from proxima_traffic.mtproto_transport import (
    ExactMTProxyAbridged,
    ExactMTProxyRandomized,
    MTProxyFakeTLS,
)
from proxima_traffic.proxies import (
    ProxyInputError,
    _ProxyProbeResult,
    mtproto_connection_type,
    parse_proxy,
    proxy_import_values,
)
from proxima_traffic.services import ConflictError

KEY = bytes.fromhex("0123456789abcdef0123456789abcdef")


@pytest.mark.parametrize(
    "raw,transport",
    [
        (KEY, ExactMTProxyAbridged),
        (bytes.fromhex("dd" + "11" * 15), ExactMTProxyAbridged),
        (bytes.fromhex("ee" + "11" * 15), ExactMTProxyAbridged),
        (b"\xdd" + KEY, ExactMTProxyRandomized),
        (b"\xee" + KEY + b"example.com", MTProxyFakeTLS),
    ],
)
def test_secret_encodings_have_the_same_identity_and_transport(raw, transport):
    encodings = [
        raw.hex(),
        raw.hex().upper(),
        base64.b64encode(raw).decode(),
        base64.urlsafe_b64encode(raw).decode().rstrip("="),
    ]
    proxies = [
        parse_proxy(f"tg://proxy?server=PROXY.example.&port=443&secret={value}")
        for value in encodings
    ]
    assert len({proxy.fingerprint for proxy in proxies}) == 1
    for proxy in proxies:
        assert proxy.password == raw.hex()
        assert mtproto_connection_type(proxy.password) is transport
        assert proxy.password not in repr(proxy)
        assert transport.normalize_secret(proxy.password) == decode_mtproxy_secret(raw.hex()).key


@pytest.mark.parametrize(
    "secret",
    [
        "abcd",
        "zz" * 16,
        "01" * 15,
        "01" * 17,
        "ee" + KEY.hex(),
        "ee" + KEY.hex() + b"bad/domain".hex(),
    ],
)
def test_malformed_secrets_fail_before_connecting(secret):
    with pytest.raises(ProxyInputError, match="secret"):
        parse_proxy(f"tg://proxy?server=proxy.example&port=443&secret={secret}")


def test_ipv6_links_survive_pasted_text_and_canonical_urls():
    link = f"mtproto://[2001:db8::1]:443?secret={KEY.hex()}"
    values = proxy_import_values(f"[{link}]\nConnect: {link},")
    assert len(values) == 2
    assert parse_proxy(values[0]).host == "2001:db8::1"
    assert parse_proxy(values[0]).fingerprint == parse_proxy(values[1]).fingerprint


@pytest.mark.parametrize("host", ["bad/host", "user@host", "host:443", "bad host", "-bad.test"])
def test_invalid_mtproto_server_is_not_stored(host):
    with pytest.raises(ProxyInputError, match="server"):
        parse_proxy(f"tg://proxy?server={host}&port=443&secret={KEY.hex()}")


async def proxy_row(app):
    service = app.state.proxy_service
    async with app.state.database.session_factory() as session:
        proxy = ProxyEndpoint(
            label="MTProxy",
            protocol=ProxyProtocol.MTPROTO,
            host="proxy.example",
            port=443,
            fingerprint="test-mtproxy",
            password_encrypted=service._cipher.encrypt(KEY.hex()),
        )
        session.add(proxy)
        await session.commit()
        return proxy.id


@pytest.mark.parametrize("change", ["disabled", "secret"])
async def test_late_proxy_check_cannot_overwrite_new_settings(app, monkeypatch, change):
    service = app.state.proxy_service
    proxy_id = await proxy_row(app)

    async def probe(*args):
        if change == "disabled":
            await service.toggle_proxy(proxy_id)
        else:
            await service.replace_proxy_url(
                proxy_id,
                f"mtproto://proxy.example:443?secret={'11' * 16}",
            )
        return _ProxyProbeResult(True, 1, None, None)

    monkeypatch.setattr(service, "_probe_mtproto_proxy", probe)
    with pytest.raises(ConflictError, match="изменились"):
        await service.check_proxy(proxy_id)
    view = await service.get_proxy(proxy_id)
    assert view.proxy.success_count == 0
    assert view.proxy.last_checked_at is None
    assert view.proxy.status == (
        ProxyStatus.DISABLED if change == "disabled" else ProxyStatus.UNKNOWN
    )


async def test_missing_api_settings_do_not_condemn_the_proxy(app):
    service = app.state.proxy_service
    proxy_id = await proxy_row(app)
    with pytest.raises(ConflictError, match="API ID"):
        await service.check_proxy(proxy_id)
    view = await service.get_proxy(proxy_id)
    assert view.proxy.status == ProxyStatus.UNKNOWN
    assert view.proxy.failure_count == 0


async def test_check_all_isolates_a_failed_or_changed_route(app, monkeypatch):
    service = app.state.proxy_service
    proxy_id = await proxy_row(app)

    async def check(proxy_id, **kwargs):
        raise ConflictError("Настройки изменились")

    monkeypatch.setattr(service, "check_proxy", check)
    results = await service.check_all()
    assert len(results) == 1 and results[0].proxy_id == proxy_id
    assert results[0].healthy is False
    assert results[0].error == "Настройки изменились"


async def test_import_deduplicates_hex_and_base64_and_encrypts_the_secret(app):
    raw = b"\xee" + KEY + b"example.com"
    values = [raw.hex(), raw.hex().upper(), base64.urlsafe_b64encode(raw).decode()]
    service = app.state.proxy_service
    result = await service.import_proxies(
        [f"tg://proxy?server=proxy.example&port=443&secret={value}" for value in values],
        group_name="MTProto",
    )
    assert result.added == 1 and result.skipped == 2 and result.invalid == 0
    page = await service.list_proxies(0, 7)
    assert len(page.items) == 1
    proxy = page.items[0].proxy
    assert raw.hex() not in proxy.password_encrypted
    assert service._cipher.decrypt(proxy.password_encrypted) == raw.hex()
