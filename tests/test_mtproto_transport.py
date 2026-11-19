"""A local proxy verifies Fake TLS authentication and encrypted MTProxy I/O."""

import asyncio
import hashlib
import hmac
import logging
import os
import struct
import time
from collections import defaultdict

import pytest
from telethon.crypto import AESModeCTR

from proxima_traffic.mtproto_transport import MTProxyFakeTLS, _TLSReader

KEY = bytes.fromhex("0123456789abcdef0123456789abcdef")
SECRET = "ee" + KEY.hex() + b"example.com".hex()


def record(kind, data):
    return bytes([kind, 3, 3]) + len(data).to_bytes(2, "big") + data


async def read_record(reader):
    header = await reader.readexactly(5)
    return header, await reader.readexactly(int.from_bytes(header[3:], "big"))


@pytest.mark.parametrize("outcome", ["success", "wrong_secret", "timeout"])
async def test_fake_tls_authenticates_then_exchanges_encrypted_packets(outcome):
    peer_closed = asyncio.Event()
    server_done = asyncio.Event()
    errors = []
    received = []

    async def serve(reader, writer):
        try:
            header, hello = await read_record(reader)
            assert header[:3] == b"\x16\x03\x01"
            assert b"example.com" in hello
            client_random = hello[6:38]
            unsigned = bytearray(header + hello)
            unsigned[11:43] = bytes(32)
            digest = hmac.digest(KEY, unsigned, "sha256")
            assert digest[:28] == client_random[:28]
            timestamp = int.from_bytes(
                bytes(a ^ b for a, b in zip(digest[28:], client_random[28:], strict=True)), "little"
            )
            assert abs(timestamp - int(time.time())) < 60
            if outcome == "timeout":
                assert await reader.read() == b""
                peer_closed.set()
                return
            session_id = hello[39 : 39 + hello[38]]
            body = (
                b"\x03\x03"
                + bytes(32)
                + bytes([len(session_id)])
                + session_id
                + b"\x13\x01\x00\x00\x06\x00\x2b\x00\x02\x03\x04"
            )
            server_hello = record(0x16, b"\x02" + len(body).to_bytes(3, "big") + body)
            response = bytearray(
                server_hello + record(0x14, b"\x01") + record(0x17, os.urandom(64))
            )
            signing_key = KEY if outcome == "success" else bytes(16)
            response[11:43] = hmac.digest(signing_key, client_random + response, "sha256")
            # Real networks may fragment a TLS record at arbitrary byte offsets.
            writer.write(response[:17])
            await writer.drain()
            writer.write(response[17:])
            await writer.drain()
            if outcome == "wrong_secret":
                assert await reader.read() == b""
                peer_closed.set()
                return
            ccs_header, ccs = await read_record(reader)
            assert ccs_header[0] == 0x14 and ccs == b"\x01"
            _, obfuscated_header = await read_record(reader)
            assert len(obfuscated_header) == 64
            key = hashlib.sha256(obfuscated_header[8:40] + KEY).digest()
            incoming = AESModeCTR(key, obfuscated_header[40:56])
            decoded_header = incoming.encrypt(obfuscated_header)
            assert decoded_header[56:60] == b"\xdd" * 4
            assert decoded_header[60:62] == b"\x02\x00"
            _, packet = await read_record(reader)
            packet = incoming.encrypt(packet)
            packet_length = struct.unpack("<I", packet[:4])[0]
            received.append(packet[4 : 4 + packet_length - packet_length % 4])
            reversed_header = obfuscated_header[55:7:-1]
            outgoing_key = hashlib.sha256(reversed_header[:32] + KEY).digest()
            outgoing = AESModeCTR(outgoing_key, reversed_header[32:48])
            response = outgoing.encrypt(struct.pack("<I", 32) + b"pong" * 8)
            writer.write(record(0x17, response[:7]) + record(0x17, response[7:]))
            await writer.drain()
            await reader.read()
        except BaseException as exc:
            errors.append(exc)
        finally:
            writer.close()
            await writer.wait_closed()
            server_done.set()

    server = await asyncio.start_server(serve, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    connection = MTProxyFakeTLS(
        "149.154.167.51",
        443,
        2,
        loggers=defaultdict(lambda: logging.getLogger("test.fake_tls")),
        proxy=("127.0.0.1", port, SECRET),
    )
    try:
        if outcome == "success":
            await connection.connect(timeout=2)
            await connection.send(b"ping" * 8)
            assert await asyncio.wait_for(connection.recv(), timeout=2) == b"pong" * 8
            assert received == [b"ping" * 8]
        else:
            with pytest.raises(TimeoutError if outcome == "timeout" else ConnectionError):
                await connection.connect(timeout=0.2 if outcome == "timeout" else 2)
            await asyncio.wait_for(peer_closed.wait(), timeout=2)
    finally:
        await connection.disconnect()
        server.close()
        await server.wait_closed()
        await asyncio.wait_for(server_done.wait(), timeout=2)
    assert errors == []


async def test_fake_tls_rejects_unbounded_records_before_reading_their_body():
    reader = asyncio.StreamReader()
    reader.feed_data(b"\x17\x03\x03\xff\xff")
    with pytest.raises(ConnectionError, match="некорректную запись"):
        await _TLSReader(reader).readexactly(1)
