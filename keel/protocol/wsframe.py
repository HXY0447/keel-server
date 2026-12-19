"""RFC 6455 framing: frame codec and message assembly. No I/O.

Kept free of sockets and asyncio on purpose. Framing is where a WebSocket
implementation is actually wrong in subtle ways - a control frame inside a
fragmented message, a payload length that switches encoding at 126 bytes, a
client that forgets to mask - and none of that needs a connection to test.

Two asymmetries of the protocol shape this module:

* **Masking is directional.** A client MUST mask every frame it sends; a server
  MUST NOT mask any. The reader therefore *requires* the mask bit and the
  encoder never sets it. Accepting an unmasked client frame would be a
  protocol violation, not a lenient default.
* **Control frames are out of band.** Ping/pong/close may appear between the
  fragments of a data message and must never be buffered with them, so the
  reader returns frames and :class:`MessageAssembler` - not the reader - owns
  fragmentation.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

__all__ = [
    "CLOSE_ABNORMAL",
    "CLOSE_GOING_AWAY",
    "CLOSE_INTERNAL",
    "CLOSE_INVALID_DATA",
    "CLOSE_NORMAL",
    "CLOSE_NO_STATUS",
    "CLOSE_PROTOCOL_ERROR",
    "CLOSE_TOO_BIG",
    "CLOSE_UNSUPPORTED",
    "CONTROL_OPCODES",
    "Frame",
    "FrameError",
    "FrameReader",
    "MessageAssembler",
    "OP_BINARY",
    "OP_CLOSE",
    "OP_CONT",
    "OP_PING",
    "OP_PONG",
    "OP_TEXT",
    "decode_close",
    "encode",
    "encode_close",
    "valid_close_code",
]

OP_CONT = 0x0
OP_TEXT = 0x1
OP_BINARY = 0x2
OP_CLOSE = 0x8
OP_PING = 0x9
OP_PONG = 0xA

DATA_OPCODES = frozenset({OP_TEXT, OP_BINARY})
CONTROL_OPCODES = frozenset({OP_CLOSE, OP_PING, OP_PONG})
_KNOWN_OPCODES = DATA_OPCODES | CONTROL_OPCODES | {OP_CONT}

CLOSE_NORMAL = 1000
CLOSE_GOING_AWAY = 1001
CLOSE_PROTOCOL_ERROR = 1002
CLOSE_UNSUPPORTED = 1003
#: Never appears on the wire: it means "the close frame carried no status".
CLOSE_NO_STATUS = 1005
#: Never appears on the wire: it means "the connection died without a close".
CLOSE_ABNORMAL = 1006
CLOSE_INVALID_DATA = 1007
CLOSE_TOO_BIG = 1009
CLOSE_INTERNAL = 1011

#: A control frame payload is capped by the spec; anything longer cannot be
#: parsed unambiguously and is a protocol error rather than a truncation.
MAX_CONTROL_PAYLOAD = 125
#: A close reason is a control payload minus the two status bytes, and it is
#: UTF-8, so the byte cap is what matters (not the character count).
MAX_CLOSE_REASON = MAX_CONTROL_PAYLOAD - 2


class FrameError(Exception):
    """The peer violated the framing rules. ``code`` is the close code to send."""

    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True, slots=True)
class Frame:
    fin: bool
    opcode: int
    payload: bytes

    @property
    def is_control(self) -> bool:
        return self.opcode in CONTROL_OPCODES


def valid_close_code(code: int) -> bool:
    """Which status codes may appear in a close frame (RFC 6455 §7.4).

    1004/1005/1006/1015 are reserved for local reporting and must never be
    transmitted; 0-999 are unused; 1012-1014 are IANA-registered but not part
    of RFC 6455, so they are accepted as "application defined" territory.
    """
    if code in (1005, 1006, 1015):
        return False
    if 3000 <= code <= 4999:
        return True
    if 1000 <= code <= 1003:
        return True
    if 1007 <= code <= 1014:
        return True
    return False


def encode(opcode: int, payload: bytes = b"", *, fin: bool = True) -> bytes:
    """Encode a server-to-client frame (never masked)."""
    length = len(payload)
    header = bytearray()
    header.append((0x80 if fin else 0x00) | (opcode & 0x0F))
    if length < 126:
        header.append(length)
    elif length < 1 << 16:
        header.append(126)
        header += length.to_bytes(2, "big")
    else:
        header.append(127)
        header += length.to_bytes(8, "big")
    return bytes(header) + payload


def encode_close(code: int = CLOSE_NORMAL, reason: str = "") -> bytes:
    if not valid_close_code(code):
        raise ValueError(f"close code {code} may not be sent on the wire")
    encoded = reason.encode("utf-8")
    if len(encoded) > MAX_CLOSE_REASON:
        # The original encoding is valid. Only the last code point can be partial.
        encoded = encoded[:MAX_CLOSE_REASON].decode("utf-8", "ignore").encode("utf-8")
    return encode(OP_CLOSE, code.to_bytes(2, "big") + encoded)


def decode_close(payload: bytes) -> tuple[int, str]:
    """Parse a close payload into ``(code, reason)``.

    An empty payload is legal and means "no status"; it is reported as 1005 so
    the application does not have to special-case it.
    """
    if not payload:
        return CLOSE_NO_STATUS, ""
    if len(payload) == 1:
        raise FrameError(CLOSE_PROTOCOL_ERROR, "close frame with a 1-byte payload")
    code = int.from_bytes(payload[:2], "big")
    if not valid_close_code(code):
        raise FrameError(CLOSE_PROTOCOL_ERROR, f"invalid close code {code}")
    try:
        reason = payload[2:].decode("utf-8")
    except UnicodeDecodeError:
        raise FrameError(CLOSE_INVALID_DATA, "close reason is not valid UTF-8") from None
    return code, reason


class FrameReader:
    """Incremental parser: feed bytes in, get whole frames out.

    Not thread safe and not re-entrant; one per connection. Incomplete frames
    stay buffered until more bytes arrive - the caller never sees a partial
    frame, which is what makes the session layer simple.
    """

    __slots__ = ("_buf", "_max_payload")

    def __init__(self, *, max_payload: int) -> None:
        self._buf = bytearray()
        self._max_payload = max(1, int(max_payload))

    @property
    def buffered(self) -> int:
        return len(self._buf)

    def feed(self, data: bytes) -> list[Frame]:
        """Append ``data`` and return every complete frame now available."""
        if data:
            self._buf += data
        frames: list[Frame] = []
        while True:
            frame = self._parse_one()
            if frame is None:
                return frames
            frames.append(frame)

    # ------------------------------------------------------------------
    def _parse_one(self) -> Frame | None:
        buf = self._buf
        if len(buf) < 2:
            return None
        first, second = buf[0], buf[1]
        fin = bool(first & 0x80)
        opcode = first & 0x0F
        if first & 0x70:
            # No extension was negotiated, so RSV1-3 must be zero. Guessing would
            # silently corrupt the stream of a client that assumes compression.
            raise FrameError(CLOSE_PROTOCOL_ERROR, "reserved bits set with no extension")
        if opcode not in _KNOWN_OPCODES:
            raise FrameError(CLOSE_PROTOCOL_ERROR, f"unknown opcode 0x{opcode:x}")
        if not second & 0x80:
            raise FrameError(CLOSE_PROTOCOL_ERROR, "client frame is not masked")

        length = second & 0x7F
        offset = 2
        if opcode in CONTROL_OPCODES:
            if not fin:
                raise FrameError(CLOSE_PROTOCOL_ERROR, "fragmented control frame")
            if length > MAX_CONTROL_PAYLOAD:
                raise FrameError(CLOSE_PROTOCOL_ERROR, "control frame payload > 125")
        if length == 126:
            if len(buf) < offset + 2:
                return None
            length = int.from_bytes(buf[offset : offset + 2], "big")
            offset += 2
        elif length == 127:
            if len(buf) < offset + 8:
                return None
            length = int.from_bytes(buf[offset : offset + 8], "big")
            offset += 8
            if length >> 63:  # pragma: no cover - only a hostile encoder does this
                raise FrameError(CLOSE_PROTOCOL_ERROR, "payload length is negative")
        if length > self._max_payload:
            # Checked before waiting for the bytes: a peer that announces a
            # 4 GiB frame must not be given 4 GiB of buffer first.
            raise FrameError(
                CLOSE_TOO_BIG, f"frame payload {length} exceeds the {self._max_payload} limit"
            )
        if len(buf) < offset + 4:
            return None
        mask = bytes(buf[offset : offset + 4])
        offset += 4
        end = offset + length
        if len(buf) < end:
            return None
        payload = _apply_mask(buf[offset:end], mask)
        del buf[:end]
        return Frame(fin, opcode, payload)


def _apply_mask(data: Any, mask: bytes) -> bytes:
    """XOR ``data`` with the 4-byte ``mask``, repeated."""
    length = len(data)
    if not length:
        return b""
    key = (mask * (length // 4 + 1))[:length]
    return (int.from_bytes(data, "big") ^ int.from_bytes(key, "big")).to_bytes(length, "big")


class MessageAssembler:
    """Reassembles fragmented data messages.

    Control frames never reach here. A continuation without a started message is
    a protocol error, and the running total is capped so a peer cannot turn a
    slow trickle of 1 KiB fragments into unbounded memory.
    """

    __slots__ = ("_max_size", "_opcode", "_parts", "_size")

    def __init__(self, *, max_size: int) -> None:
        self._max_size = max(1, int(max_size))
        self._opcode = 0
        self._parts: list[bytes] = []
        self._size = 0

    @property
    def in_progress(self) -> bool:
        return self._opcode != 0

    def reset(self) -> None:
        self._opcode = 0
        self._parts = []
        self._size = 0

    def add(self, frame: Frame) -> tuple[int, bytes] | None:
        """Add one data frame; return ``(opcode, payload)`` when a message ends."""
        if frame.opcode == OP_CONT:
            if not self._opcode:
                raise FrameError(
                    CLOSE_PROTOCOL_ERROR, "continuation frame without a message in progress"
                )
        else:
            if self._opcode:
                raise FrameError(
                    CLOSE_PROTOCOL_ERROR, "new data frame inside a fragmented message"
                )
            self._opcode = frame.opcode
            self._parts = []
            self._size = 0

        self._size += len(frame.payload)
        if self._size > self._max_size:
            raise FrameError(
                CLOSE_TOO_BIG,
                f"message exceeds the {self._max_size} byte limit",
            )
        self._parts.append(frame.payload)
        if not frame.fin:
            return None

        opcode, payload = self._opcode, b"".join(self._parts)
        self.reset()
        return opcode, payload
