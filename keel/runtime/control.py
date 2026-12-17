"""Worker-side view of the control channel.

The framing lives in :mod:`keel.supervisor.control` because both ends must agree
byte for byte. This module exists so that worker code imports from ``runtime``
and never from ``supervisor`` - the dependency direction stays one-way, which is
what keeps a stray import from dragging the whole master into a worker process.
"""

from __future__ import annotations

from keel.supervisor.control import (  # noqa: F401  (re-exported API)
    PROTO_VERSION,
    ChannelError,
    ChannelFull,
    Frame,
    FrameDecoder,
    Heartbeat,
    HeartbeatState,
    Message,
    Peer,
    decode_heartbeat,
    encode_heartbeat,
    encode_json,
    heartbeat_payload,
)

__all__ = [
    "PROTO_VERSION",
    "ChannelError",
    "ChannelFull",
    "Frame",
    "FrameDecoder",
    "Heartbeat",
    "HeartbeatState",
    "Message",
    "Peer",
    "decode_heartbeat",
    "encode_heartbeat",
    "encode_json",
    "heartbeat_payload",
]
