"""Length-prefixed TCP peer wire protocol framing and message codecs (Contract 3).

Wire format:
  +-----------------------+------------------+-------------------+
  | length (4B, uint32 BE)| type (1B, uint8) | payload (len - 1) |
  +-----------------------+------------------+-------------------+
"""

from __future__ import annotations

import asyncio
import json
import struct
from enum import IntEnum
from typing import Any

PROTOCOL_NAME = "P2PTORRENT/1.0"
MAX_MESSAGE_LENGTH = 16 * 1024 * 1024  # 16 MiB safety limit

_HEADER_STRUCT = struct.Struct("!IB")  # 4-byte length + 1-byte type
_LEN_STRUCT = struct.Struct("!I")
_INDEX_STRUCT = struct.Struct("!I")


class ProtocolError(Exception):
    """Raised when an invalid or malformed peer wire message is received."""


class MessageType(IntEnum):
    """Contract 3 peer wire message IDs (0–10)."""

    KEEPALIVE = 0
    CHOKE = 1
    UNCHOKE = 2
    INTERESTED = 3
    NOT_INTERESTED = 4
    HAVE = 5
    BITFIELD = 6
    REQUEST = 7
    PIECE = 8
    CANCEL = 9
    HANDSHAKE = 10


def encode_frame(msg_type: MessageType | int, payload: bytes = b"") -> bytes:
    """Encode a wire frame as ``[4B uint32 length][1B uint8 type][payload]``."""
    mtype = MessageType(msg_type)
    length = 1 + len(payload)
    if length > MAX_MESSAGE_LENGTH:
        raise ProtocolError(f"Outgoing frame too large: {length} bytes")
    return _HEADER_STRUCT.pack(length, int(mtype)) + payload


async def write_frame(
    writer: asyncio.StreamWriter,
    msg_type: MessageType | int,
    payload: bytes = b"",
) -> None:
    """Write a length-prefixed frame to an asyncio StreamWriter and drain."""
    writer.write(encode_frame(msg_type, payload))
    await writer.drain()


async def read_frame(
    reader: asyncio.StreamReader,
    timeout: float | None = None,
) -> tuple[MessageType, bytes] | None:
    """Read a single length-prefixed frame from an asyncio StreamReader.

    Returns ``None`` on clean EOF before the length prefix.
    Raises ``ProtocolError`` on truncated frames, invalid length, or unknown type.
    """
    try:
        len_coro = reader.readexactly(4)
        raw_len = await (
            asyncio.wait_for(len_coro, timeout=timeout) if timeout is not None else len_coro
        )
    except asyncio.IncompleteReadError as exc:
        if len(exc.partial) == 0:
            return None
        raise ProtocolError("Unexpected EOF while reading frame length") from exc

    (length,) = _LEN_STRUCT.unpack(raw_len)
    if length < 1 or length > MAX_MESSAGE_LENGTH:
        raise ProtocolError(f"Invalid frame length: {length}")

    try:
        body_coro = reader.readexactly(length)
        body = await (
            asyncio.wait_for(body_coro, timeout=timeout) if timeout is not None else body_coro
        )
    except asyncio.IncompleteReadError as exc:
        raise ProtocolError("Unexpected EOF while reading frame body") from exc

    raw_type = body[0]
    try:
        msg_type = MessageType(raw_type)
    except ValueError as exc:
        raise ProtocolError(f"Unknown message type ID: {raw_type}") from exc

    return msg_type, body[1:]


def encode_handshake(
    info_hash: str,
    peer_id: str,
    listen_port: int,
    protocol: str = PROTOCOL_NAME,
) -> bytes:
    """Encode HANDSHAKE payload as UTF-8 JSON (Contract 3)."""
    obj = {
        "protocol": protocol,
        "info_hash": info_hash,
        "peer_id": peer_id,
        "listen_port": int(listen_port),
    }
    return json.dumps(obj, separators=(",", ":")).encode("utf-8")


def decode_handshake(payload: bytes) -> dict[str, Any]:
    """Decode and validate a HANDSHAKE UTF-8 JSON payload."""
    try:
        obj = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError(f"Malformed HANDSHAKE JSON: {exc}") from exc

    if not isinstance(obj, dict):
        raise ProtocolError("HANDSHAKE payload must be a JSON object")

    for field in ("protocol", "info_hash", "peer_id", "listen_port"):
        if field not in obj:
            raise ProtocolError(f"HANDSHAKE missing field: {field}")

    if obj["protocol"] != PROTOCOL_NAME:
        raise ProtocolError(f"Unsupported protocol: {obj['protocol']!r}")
    if not isinstance(obj["info_hash"], str) or not obj["info_hash"]:
        raise ProtocolError("HANDSHAKE info_hash must be a non-empty string")
    if not isinstance(obj["peer_id"], str) or not obj["peer_id"]:
        raise ProtocolError("HANDSHAKE peer_id must be a non-empty string")
    port = obj["listen_port"]
    if isinstance(port, bool) or not isinstance(port, int) or not (0 <= port <= 65535):
        raise ProtocolError(f"HANDSHAKE listen_port invalid: {port!r}")

    return obj


def encode_index(chunk_index: int) -> bytes:
    """Encode a uint32 chunk index for HAVE, REQUEST, or CANCEL."""
    if chunk_index < 0 or chunk_index > 0xFFFFFFFF:
        raise ValueError(f"chunk_index out of uint32 range: {chunk_index}")
    return _INDEX_STRUCT.pack(chunk_index)


def decode_index(payload: bytes) -> int:
    """Decode a uint32 chunk index for HAVE, REQUEST, or CANCEL."""
    if len(payload) != 4:
        raise ProtocolError(f"Expected 4-byte chunk index payload, got {len(payload)} bytes")
    (idx,) = _INDEX_STRUCT.unpack(payload)
    return idx


def encode_piece(chunk_index: int, data: bytes) -> bytes:
    """Encode a PIECE payload as ``uint32 chunk_index + raw bytes``."""
    return encode_index(chunk_index) + data


def decode_piece(payload: bytes) -> tuple[int, bytes]:
    """Decode a PIECE payload into ``(chunk_index, raw_bytes)``."""
    if len(payload) < 4:
        raise ProtocolError(f"PIECE payload too short: {len(payload)} bytes")
    (idx,) = _INDEX_STRUCT.unpack(payload[:4])
    return idx, payload[4:]
