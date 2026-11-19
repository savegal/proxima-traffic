"""Canonical MTProxy secret formats shared by import, probes and account transport."""

import base64
import binascii
import re
from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class MTProxySecret:
    encoded: str = field(repr=False)
    key: bytes = field(repr=False)
    mode: str
    domain: str | None = None


def decode_mtproxy_secret(value: str) -> MTProxySecret:
    secret = value.strip()
    if not secret or len(secret) > 512:
        raise ValueError("некорректная длина secret MTProto")
    try:
        if re.fullmatch(r"[0-9a-fA-F]+", secret) and len(secret) % 2 == 0:
            raw = bytes.fromhex(secret)
        else:
            raw = base64.b64decode(
                secret + "=" * (-len(secret) % 4),
                altchars=b"-_",
                validate=True,
            )
    except (ValueError, binascii.Error) as exc:
        raise ValueError("secret MTProto должен быть HEX или Base64") from exc
    if len(raw) == 16:
        return MTProxySecret(raw.hex(), raw, "classic")
    if len(raw) == 17 and raw[0] == 0xDD:
        return MTProxySecret(raw.hex(), raw[1:], "dd")
    if 18 <= len(raw) <= 199 and raw[0] == 0xEE:
        try:
            domain = raw[17:].decode("ascii")
        except UnicodeDecodeError as exc:
            raise ValueError("в ee-secret должен быть ASCII-домен Fake TLS") from exc
        labels = domain.split(".")
        if not all(
            re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?", label)
            for label in labels
        ):
            raise ValueError("в ee-secret указан некорректный домен Fake TLS")
        return MTProxySecret(raw.hex(), raw[1:17], "ee", domain)
    raise ValueError("secret MTProto: 16 байт, dd + 16 байт или ee + 16 байт + домен Fake TLS")
