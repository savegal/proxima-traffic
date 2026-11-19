"""Telethon MTProxy transports, including authenticated ee/Fake TLS framing.

The fake TLS authentication follows TDLib's TlsInit protocol: a ClientHello
random contains a keyed digest and timestamp, and the server proves the secret
with a digest over both hellos. MTProto still supplies session encryption.
No TLS certificate checks are bypassed: OpenSSL is used only to construct the
public ClientHello bytes; this protocol does not negotiate a real TLS session.
"""

import asyncio
import hmac
import ssl
import time

from telethon.network.connection.tcpmtproxy import (
    ConnectionTcpMTProxyAbridged,
    ConnectionTcpMTProxyRandomizedIntermediate,
)

from proxima_traffic.mtproto_secret import decode_mtproxy_secret

_CCS = b"\x14\x03\x03\x00\x01\x01"
_MAX_RECORD = 18432


def _client_hello(key: bytes, domain: str) -> bytes:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.maximum_version = ssl.TLSVersion.TLSv1_3
    context.set_alpn_protocols(["h2", "http/1.1"])
    outgoing = ssl.MemoryBIO()
    connection = context.wrap_bio(ssl.MemoryBIO(), outgoing, server_hostname=domain)
    try:
        connection.do_handshake()
    except ssl.SSLWantReadError:
        pass
    hello = bytearray(outgoing.read())
    if len(hello) < 43 or hello[:3] != b"\x16\x03\x01":
        raise ConnectionError("Не удалось подготовить Fake TLS ClientHello")
    hello[11:43] = bytes(32)
    digest = bytearray(hmac.digest(key, hello, "sha256"))
    timestamp = int(time.time()).to_bytes(4, "little")
    digest[28:32] = bytes(a ^ b for a, b in zip(digest[28:32], timestamp, strict=True))
    hello[11:43] = digest
    return bytes(hello)


async def _read_record(reader: asyncio.StreamReader, expected: int) -> bytes:
    header = await reader.readexactly(5)
    length = int.from_bytes(header[3:5], "big")
    if header[:3] != bytes([expected, 3, 3]) or not 0 < length <= _MAX_RECORD:
        raise ConnectionError("MTProxy вернул некорректную запись Fake TLS")
    return header + await reader.readexactly(length)


async def _handshake(reader, writer, key: bytes, domain: str) -> None:
    hello = _client_hello(key, domain)
    writer.write(hello)
    await writer.drain()
    server_hello = await _read_record(reader, 0x16)
    if len(server_hello) < 43 or server_hello[5] != 2:
        raise ConnectionError("MTProxy не подтвердил Fake TLS ServerHello")
    ccs = await _read_record(reader, 0x14)
    if ccs != _CCS:
        raise ConnectionError("MTProxy вернул некорректный Fake TLS ChangeCipherSpec")
    application = await _read_record(reader, 0x17)
    response = bytearray(server_hello + ccs + application)
    observed = bytes(response[11:43])
    response[11:43] = bytes(32)
    expected = hmac.digest(key, hello[11:43] + response, "sha256")
    if not hmac.compare_digest(observed, expected):
        raise ConnectionError("MTProxy не подтвердил secret при подключении Fake TLS")


class _TLSReader:
    def __init__(self, reader):
        self._reader = reader
        self._buffer = bytearray()

    async def readexactly(self, length: int) -> bytes:
        while len(self._buffer) < length:
            record = await _read_record(self._reader, 0x17)
            self._buffer.extend(record[5:])
        result = bytes(self._buffer[:length])
        del self._buffer[:length]
        return result


class _TLSWriter:
    def __init__(self, writer):
        self._writer = writer
        self._started = False

    def write(self, data):
        if not data:
            return
        if not self._started:
            self._writer.write(_CCS)
            self._started = True
        for offset in range(0, len(data), 16384):
            chunk = data[offset : offset + 16384]
            self._writer.write(b"\x17\x03\x03" + len(chunk).to_bytes(2, "big") + chunk)

    def __getattr__(self, name):
        return getattr(self._writer, name)


class ExactMTProxyAbridged(ConnectionTcpMTProxyAbridged):
    @staticmethod
    def normalize_secret(secret):
        # Telethon strips a textual dd/ee even if it is part of a classic key.
        return decode_mtproxy_secret(secret).key


class ExactMTProxyRandomized(ConnectionTcpMTProxyRandomizedIntermediate):
    normalize_secret = staticmethod(ExactMTProxyAbridged.normalize_secret)


class MTProxyFakeTLS(ExactMTProxyRandomized):
    def __init__(self, ip, port, dc_id, *, loggers, proxy=None, local_addr=None):
        parsed = decode_mtproxy_secret(proxy[2])
        if parsed.mode != "ee":
            raise ValueError("Для Fake TLS нужен ee-secret с доменом")
        self._tls_domain = parsed.domain
        super().__init__(ip, port, dc_id, loggers=loggers, proxy=proxy, local_addr=local_addr)
        self._local_addr = local_addr

    async def _connect(self, timeout=None, ssl=None):  # noqa: ASYNC109 - Telethon override
        local_addr = self._local_addr
        if isinstance(local_addr, str):
            local_addr = (local_addr, 0)
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(self._ip, self._port, local_addr=local_addr),
            timeout=timeout,
        )
        try:
            await asyncio.wait_for(
                _handshake(reader, writer, self._secret, self._tls_domain),
                timeout=timeout,
            )
            self._reader = _TLSReader(reader)
            self._writer = _TLSWriter(writer)
            self._codec = self.packet_codec(self)
            self._init_conn()
            await self._writer.drain()
        except BaseException:
            writer.close()
            try:
                await asyncio.wait_for(writer.wait_closed(), timeout=2)
            except (OSError, TimeoutError):
                pass
            raise
