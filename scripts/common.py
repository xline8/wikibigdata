"""Shared event schema and pseudonymisation for the UTS experiments."""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
import json
import os
from typing import Any, Mapping

TOPIC = os.getenv("KAFKA_TOPIC", "wiki_recentchange_raw")
BROKER = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
SSE_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
MIN_ANON_SALT_LENGTH = 16
REQUIRED_EVENT_FIELDS = ("id", "type", "wiki", "timestamp")


def anonymous_user(value: Any, salt: str) -> str:
    """Return a stable HMAC pseudonym for an IP, or preserve a username."""
    user = str(value or "")
    try:
        canonical_ip = ipaddress.ip_address(user).compressed
    except ValueError:
        return user

    if len(salt) < MIN_ANON_SALT_LENGTH:
        raise ValueError(
            f"ANON_SALT harus memiliki minimal {MIN_ANON_SALT_LENGTH} karakter"
        )

    digest = hmac.new(
        salt.encode("utf-8"),
        canonical_ip.encode("ascii"),
        hashlib.sha256,
    ).hexdigest()
    return f"anon_{digest[:24]}"


def _required_fields(event: Mapping[str, Any]) -> None:
    missing = [field for field in REQUIRED_EVENT_FIELDS if event.get(field) is None]
    if missing:
        raise ValueError(f"missing required fields: {','.join(missing)}")


def _length_value(length: Mapping[str, Any], name: str) -> int | None:
    value = length.get(name)
    return int(value) if value is not None else None


def normalize(event: Any, salt: str) -> dict[str, Any]:
    """Select and normalize fields used by the Kafka and Spark jobs."""
    if not isinstance(event, Mapping):
        raise TypeError("JSON root is not an object")
    _required_fields(event)
    raw_length = event.get("length")
    length = raw_length if isinstance(raw_length, Mapping) else {}

    return {
        "id": str(event["id"]),
        "type": str(event["type"]),
        "wiki": str(event["wiki"]),
        "server_name": str(event.get("server_name") or ""),
        "title": str(event.get("title") or ""),
        "namespace": int(event.get("namespace") or 0),
        "user": anonymous_user(event.get("user"), salt),
        "bot": bool(event.get("bot", False)),
        "minor": bool(event.get("minor", False)),
        "timestamp": int(event["timestamp"]),
        "length": {
            "old": _length_value(length, "old"),
            "new": _length_value(length, "new"),
        },
        "comment": str(event.get("comment") or ""),
    }


def event_key(event: Mapping[str, Any]) -> str:
    """Return the Kafka key used for one normalized event."""
    return f"{event['wiki']}:{event['id']}"


def json_bytes(value: Mapping[str, Any]) -> bytes:
    """Serialize an event compactly without losing non-ASCII titles/comments."""
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
