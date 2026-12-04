"""Shared message model and encoders for Networks-Project.

Protocol A is JSON. Protocol B is a small, percent-escaped text format.
Both carry the same Message fields so the server and clients can switch
protocols without changing the meaning of a chat message.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import re
from typing import Any
from urllib.parse import quote, unquote_to_bytes
from uuid import uuid4


PROTOCOL_VERSION = 1
SUPPORTED_TYPES = {"message", "ack", "sync_request", "error"}
JSON_PROTOCOL = "json"
CUSTOM_PROTOCOL = "custom"
_CUSTOM_PREFIX = "P1"
_CUSTOM_FIELD_COUNT = 10


class ProtocolError(ValueError):
    """Raised when a payload is malformed or violates the shared contract."""


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace(
        "+00:00", "Z"
    )


@dataclass(frozen=True, slots=True)
class Message:
    """One application-layer message shared by clients and the server.

    ``message_id`` is generated once. A client must reuse it if it retries a
    send, which lets the server recognize duplicate deliveries.
    """

    type: str
    sender: str
    message_id: str = field(default_factory=lambda: str(uuid4()))
    recipient: str = ""
    text: str = ""
    timestamp: str = field(default_factory=_utc_now)
    ack_for: str = ""
    after_id: str = ""

    def __post_init__(self) -> None:
        if self.type not in SUPPORTED_TYPES:
            raise ProtocolError(f"Unsupported message type: {self.type!r}")
        for name in (
            "sender",
            "message_id",
            "recipient",
            "text",
            "timestamp",
            "ack_for",
            "after_id",
        ):
            if not isinstance(getattr(self, name), str):
                raise ProtocolError(f"{name} must be a string")
        if not self.message_id:
            raise ProtocolError("message_id cannot be empty")
        if self.type == "ack" and not self.ack_for:
            raise ProtocolError("ack messages must name the message in ack_for")
        if self.type == "sync_request" and self.recipient:
            raise ProtocolError("sync_request recipient must be empty")


_JSON_FIELDS = (
    "version",
    "type",
    "message_id",
    "ack_for",
    "after_id",
    "sender",
    "recipient",
    "timestamp",
    "text",
)
_MESSAGE_FIELDS = _JSON_FIELDS[1:]


def _message_values(message: Message) -> dict[str, str | int]:
    return {
        "version": PROTOCOL_VERSION,
        "type": message.type,
        "message_id": message.message_id,
        "ack_for": message.ack_for,
        "after_id": message.after_id,
        "sender": message.sender,
        "recipient": message.recipient,
        "timestamp": message.timestamp,
        "text": message.text,
    }


def _message_from_values(values: dict[str, Any]) -> Message:
    if set(values) != set(_JSON_FIELDS):
        missing = sorted(set(_JSON_FIELDS) - set(values))
        extra = sorted(set(values) - set(_JSON_FIELDS))
        raise ProtocolError(f"Wrong fields (missing={missing}, extra={extra})")
    version = values["version"]
    if isinstance(version, bool) or version != PROTOCOL_VERSION:
        raise ProtocolError(f"Unsupported protocol version: {version!r}")
    for name in _MESSAGE_FIELDS:
        if not isinstance(values[name], str):
            raise ProtocolError(f"{name} must be a string")
    return Message(**{name: values[name] for name in _MESSAGE_FIELDS})


def encode_json(message: Message) -> str:
    """Encode one message as Protocol A (a JSON object)."""

    return json.dumps(_message_values(message), ensure_ascii=False, separators=(",", ":"))


def decode_json(payload: str) -> Message:
    """Decode one Protocol A JSON payload."""

    try:
        values = json.loads(payload)
    except (TypeError, json.JSONDecodeError) as exc:
        raise ProtocolError("Invalid JSON payload") from exc
    if not isinstance(values, dict):
        raise ProtocolError("A JSON message must be an object")
    return _message_from_values(values)


def _escape(value: str) -> str:
    # Encoding every reserved character means | and line breaks cannot be
    # confused with the custom protocol's field separators or TCP framing.
    return quote(value, safe="", encoding="utf-8", errors="strict")


def _unescape(value: str) -> str:
    if re.search(r"%(?![0-9A-Fa-f]{2})", value):
        raise ProtocolError("Invalid percent escape in custom payload")
    try:
        return unquote_to_bytes(value).decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise ProtocolError("Custom payload contains invalid UTF-8") from exc


def encode_custom(message: Message) -> str:
    """Encode one message as Protocol B, a percent-escaped pipe format.

    Layout: P1|1|type|message_id|ack_for|after_id|sender|recipient|timestamp|text
    """

    values = (
        str(PROTOCOL_VERSION),
        message.type,
        message.message_id,
        message.ack_for,
        message.after_id,
        message.sender,
        message.recipient,
        message.timestamp,
        message.text,
    )
    return _CUSTOM_PREFIX + "|" + "|".join(_escape(value) for value in values)


def decode_custom(payload: str) -> Message:
    """Decode one Protocol B payload."""

    if not isinstance(payload, str):
        raise ProtocolError("Custom payload must be text")
    parts = payload.split("|", _CUSTOM_FIELD_COUNT - 1)
    if len(parts) != _CUSTOM_FIELD_COUNT or parts[0] != _CUSTOM_PREFIX:
        raise ProtocolError("Malformed custom payload")
    values = [_unescape(part) for part in parts[1:]]
    if values[0] != str(PROTOCOL_VERSION):
        raise ProtocolError(f"Unsupported custom protocol version: {values[0]!r}")
    names = _MESSAGE_FIELDS
    return _message_from_values(
        {"version": PROTOCOL_VERSION, **dict(zip(names, values[1:], strict=True))}
    )


def encode(message: Message, protocol: str) -> str:
    """Encode using ``json`` or ``custom``."""

    if protocol == JSON_PROTOCOL:
        return encode_json(message)
    if protocol == CUSTOM_PROTOCOL:
        return encode_custom(message)
    raise ProtocolError(f"Unknown protocol: {protocol!r}")


def decode(payload: str, protocol: str) -> Message:
    """Decode using ``json`` or ``custom``."""

    if protocol == JSON_PROTOCOL:
        return decode_json(payload)
    if protocol == CUSTOM_PROTOCOL:
        return decode_custom(payload)
    raise ProtocolError(f"Unknown protocol: {protocol!r}")
