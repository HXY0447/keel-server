"""Master <-> worker framing.

Both ends of every channel are non-blocking sockets. The design rules that fall
out of that:

* A frame is written in one ``send`` if the socket buffer allows it; otherwise
  it stays in an outgoing bytearray and is flushed on the next tick. Nothing in
  this module may block the event loop or the master loop.
* Droppable frames (heartbeats, stats) are discarded when the queue is backed
  up. Losing a heartbeat is a signal in itself - it means the peer stopped
  reading - so it must never turn into unbounded memory growth.
* The header carries a magic byte. In containers it is entirely possible for a
  descriptor to be reused by an unrelated component; without the magic we would
  parse garbage as a message type and take an absurd action.

Wire format (little endian)::

    magic u8 | type u8 | flags u8 | length u32 | payload length bytes
"""

from __future__ import annotations

import json
import socket
import struct
from dataclasses import dataclass
from enum import IntEnum
from typing import Any

MAGIC = 0x4B  # 'K'
#: Bumped whenever a frame layout or a message payload becomes incompatible.
PROTO_VERSION = 1
HEADER = struct.Struct("<BBBI")
MAX_PAYLOAD = 64 * 1024
FLAG_MORE = 0x01

HEARTBEAT = struct.Struct("<IBBHII")


class Message(IntEnum):
    HELLO = 0x01
    READY = 0x02
    BOOT_FAILED = 0x03
    HEARTBEAT = 0x10
    DRAIN = 0x11
    DRAIN_ACK = 0x12
    SHUTDOWN_NOW = 0x13
    #: master -> worker: send me a metrics snapshot for ``id``
    COLLECT = 0x20
    #: worker -> master: the snapshot for ``id``
    METRICS = 0x21
    #: master -> worker: apply this configuration snapshot in place
    CONFIG = 0x22
    #: worker -> master: that configuration is live
    CONFIG_ACK = 0x23
    #: master -> worker: reopen the access log (logrotate sent SIGUSR1)
    REOPEN_LOG = 0x24
    #: Reserved, no producer: the heartbeat already carries ``inflight``, so a
    #: dedicated stats frame would be redundant. The id is kept stable for
    #: framing tests and for a future out-of-band stats payload.
    STATS = 0x60


class HeartbeatState(IntEnum):
    BOOTING = 0
    READY = 1
    DRAINING = 2
    DEGRADED = 3


class ChannelError(Exception):
    """The peer violated the framing contract."""


class ChannelFull(ChannelError):
    """A non-droppable frame could not be queued."""


@dataclass(frozen=True)
class Frame:
    kind: int
    flags: int
    payload: bytes

    def json(self) -> dict[str, Any]:
        try:
            value = json.loads(self.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ChannelError(f"frame 0x{self.kind:02x} is not valid JSON") from exc
        if not isinstance(value, dict):
            raise ChannelError(f"frame 0x{self.kind:02x} payload is not an object")
        return value


@dataclass(frozen=True)
class Heartbeat:
    seq: int
    state: int
    flags: int
    inflight: int
    loop_lag_ms: int
    rss_kb: int

    @property
    def lagging(self) -> bool:
        return bool(self.flags & 0x01)

    @property
    def threadpool_saturated(self) -> bool:
        return bool(self.flags & 0x02)

    @property
    def accept_paused(self) -> bool:
        return bool(self.flags & 0x04)


def encode(kind: int, payload: bytes = b"", flags: int = 0) -> bytes:
    if len(payload) > MAX_PAYLOAD:
        raise ChannelError(f"payload too large: {len(payload)} bytes")
    return HEADER.pack(MAGIC, int(kind) & 0xFF, flags & 0xFF, len(payload)) + payload


def encode_json(kind: int, value: Any, flags: int = 0) -> bytes:
    return encode(kind, json.dumps(value, separators=(",", ":")).encode("utf-8"), flags)


def heartbeat_payload(hb: Heartbeat) -> bytes:
    return HEARTBEAT.pack(
        hb.seq & 0xFFFFFFFF,
        hb.state & 0xFF,
        hb.flags & 0xFF,
        min(hb.inflight, 0xFFFF),
        min(hb.loop_lag_ms, 0xFFFFFFFF),
        min(hb.rss_kb, 0xFFFFFFFF),
    )


def encode_heartbeat(hb: Heartbeat) -> bytes:
    return encode(Message.HEARTBEAT, heartbeat_payload(hb))


def decode_heartbeat(frame: Frame) -> Heartbeat:
    if len(frame.payload) != HEARTBEAT.size:
        raise ChannelError(
            f"heartbeat payload must be {HEARTBEAT.size} bytes, got {len(frame.payload)}"
        )
    seq, state, flags, inflight, lag, rss = HEARTBEAT.unpack(frame.payload)
    return Heartbeat(seq, state, flags, inflight, lag, rss)


class FrameDecoder:
    """Incremental decoder. Feed bytes in, get whole frames out."""

    def __init__(self, max_payload: int = MAX_PAYLOAD) -> None:
        self._buf = bytearray()
        self._max_payload = max_payload
        #: Payload bytes consumed but not yet delivered (fragmentation).
        self._fragments: list[bytes] = []
        self._frag_flags = 0

    @property
    def buffered(self) -> int:
        return len(self._buf)

    def feed(self, data: bytes) -> list[Frame]:
        self._buf.extend(data)
        frames: list[Frame] = []
        while True:
            if len(self._buf) < HEADER.size:
                break
            magic, kind, flags, length = HEADER.unpack_from(self._buf, 0)
            if magic != MAGIC:
                raise ChannelError(
                    f"bad frame magic 0x{magic:02x} (expected 0x{MAGIC:02x})"
                )
            if length > self._max_payload:
                raise ChannelError(f"frame length {length} exceeds limit")
            end = HEADER.size + length
            if len(self._buf) < end:
                break
            payload = bytes(self._buf[HEADER.size : end])
            del self._buf[:end]
            if flags & FLAG_MORE:
                # Continuation frames are buffered without emitting anything:
                # a partially delivered message is never observable.
                if not self._fragments:
                    self._frag_flags = flags
                self._fragments.append(payload)
                continue
            if self._fragments:
                self._fragments.append(payload)
                frames.append(Frame(kind, self._frag_flags & ~FLAG_MORE, b"".join(self._fragments)))
                self._fragments.clear()
                continue
            frames.append(Frame(kind, flags, payload))
        return frames


class Peer:
    """One end of a framed, non-blocking socket channel."""

    def __init__(
        self,
        sock: socket.socket,
        *,
        name: str = "peer",
        queue_limit: int = 1 << 18,
    ) -> None:
        self.sock = sock
        self.name = name
        self.queue_limit = queue_limit
        self._out = bytearray()
        self._decoder = FrameDecoder()
        self.closed = False
        self.eof = False
        self.dropped = 0
        self.sent = 0

    # ---- write side ----------------------------------------------------
    @property
    def backlog(self) -> int:
        return len(self._out)

    def send(self, kind: int, payload: bytes = b"", *, droppable: bool = False) -> bool:
        if self.closed:
            return False
        if len(self._out) + len(payload) + HEADER.size > self.queue_limit:
            if droppable:
                self.dropped += 1
                return False
            raise ChannelFull(
                f"{self.name}: queue full ({len(self._out)} bytes) for frame 0x{kind:02x}"
            )
        self._out.extend(encode(kind, payload))
        self.flush()
        return True

    def send_json(self, kind: int, value: Any, *, droppable: bool = False) -> bool:
        return self.send(
            kind,
            json.dumps(value, separators=(",", ":")).encode("utf-8"),
            droppable=droppable,
        )

    def flush(self) -> None:
        while self._out and not self.closed:
            try:
                written = self.sock.send(self._out)
            except BlockingIOError:
                return
            except OSError:
                # Broken pipe: mark the peer dead instead of letting the caller
                # discover it through an unrelated exception type.
                self.closed = True
                self._out.clear()
                return
            if written <= 0:  # pragma: no cover - defensive
                return
            del self._out[:written]
            self.sent += written

    # ---- read side -----------------------------------------------------
    def recv(self, limit: int = 1 << 16) -> tuple[list[Frame], bool]:
        """Drain everything available. Returns ``(frames, eof)``."""
        frames: list[Frame] = []
        if self.closed or self.eof:
            return frames, self.eof
        while True:
            try:
                chunk = self.sock.recv(limit)
            except BlockingIOError:
                break
            except OSError:
                self.eof = True
                break
            if not chunk:
                self.eof = True
                break
            frames.extend(self._decoder.feed(chunk))
        return frames, self.eof

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        self._out.clear()
        try:
            self.sock.close()
        except OSError:  # pragma: no cover
            pass

    def __repr__(self) -> str:  # pragma: no cover - diagnostics
        return f"<Peer {self.name} backlog={len(self._out)} sent={self.sent}>"


def make_pair(name: str) -> tuple[Peer, Peer]:
    """Create a connected pair. Used by tests and by the spawner."""
    left, right = socket.socketpair()
    for sock in (left, right):
        sock.setblocking(False)
    return Peer(left, name=f"{name}.a"), Peer(right, name=f"{name}.b")


__all__ = [
    "ChannelError",
    "ChannelFull",
    "FLAG_MORE",
    "Frame",
    "FrameDecoder",
    "HEADER",
    "Heartbeat",
    "HeartbeatState",
    "MAGIC",
    "Message",
    "Peer",
    "PROTO_VERSION",
    "decode_heartbeat",
    "encode",
    "encode_heartbeat",
    "encode_json",
    "heartbeat_payload",
    "make_pair",
]
