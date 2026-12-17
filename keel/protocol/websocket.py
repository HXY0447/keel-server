"""WebSocket server side: the RFC 6455 handshake and the ASGI protocol.

Why this lives next to the HTTP connection layer instead of in the adapters:
a WebSocket is an HTTP request that *stops being HTTP*. The upgrade is decided
while the request head is parsed, the 101 has to go out through the same parser
that framed the request (h11 only exposes the bytes it already read once the
switch is acknowledged), and from that point on the socket carries frames
instead of messages. None of that is expressible behind the WSGI/ASGI adapter
boundary, so the connection owns the switch and only hands the *result* to the
ASGI adapter.

WSGI cannot pass through here at all: PEP 3333 has no way to surrender the
socket, so a WSGI mount answers 400 rather than pretending. That check is in
``http1._handle_websocket`` where the matched adapter is known.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
from dataclasses import dataclass
from typing import Any, Iterable

from keel._typing import HeaderList, Message, Scope
from keel.errors import AppProtocolError, ClientDisconnected
from keel.log import get_logger
from keel.protocol.cycle import build_scope
from keel.protocol.events import RequestStart
from keel.protocol.wsframe import (
    CLOSE_ABNORMAL,
    CLOSE_GOING_AWAY,
    CLOSE_INTERNAL,
    CLOSE_INVALID_DATA,
    CLOSE_NORMAL,
    CLOSE_NO_STATUS,
    CLOSE_TOO_BIG,
    OP_BINARY,
    OP_CLOSE,
    OP_PING,
    OP_PONG,
    OP_TEXT,
    Frame,
    FrameError,
    FrameReader,
    MessageAssembler,
    decode_close,
    encode,
    encode_close,
    valid_close_code,
)

log = get_logger("protocol.websocket")

__all__ = [
    "Handshake",
    "HandshakeError",
    "SessionResult",
    "WebSocketSession",
    "accept_key",
    "is_websocket_upgrade",
    "parse_handshake",
]

#: The fixed GUID from RFC 6455 §1.3. The accept key is not a security measure -
#: it proves the peer is a WebSocket client and not a confused HTTP cache.
_WS_GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

#: Only version 13 exists in practice (it is RFC 6455); a 426 response tells a
#: client speaking a draft version which one to use.
SUPPORTED_VERSION = b"13"

#: Inbound ASGI events held before the connection stops reading. A slow
#: application must push back on the socket instead of growing a queue.
INBOX_LIMIT = 64


class HandshakeError(Exception):
    """The request is not an acceptable WebSocket handshake."""

    def __init__(self, status: int, message: str, *, headers: HeaderList | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.message = message
        self.headers: HeaderList = headers or []


@dataclass(frozen=True, slots=True)
class Handshake:
    key: bytes
    subprotocols: tuple[str, ...]


def accept_key(key: bytes) -> bytes:
    """``base64(sha1(key + GUID))``, the value of ``Sec-WebSocket-Accept``."""
    return base64.b64encode(hashlib.sha1(key + _WS_GUID).digest())


def _values(headers: Iterable[tuple[bytes, bytes]], name: bytes) -> list[bytes]:
    return [value for key, value in headers if key.lower() == name]


def _tokens(headers: Iterable[tuple[bytes, bytes]], name: bytes) -> set[bytes]:
    out: set[bytes] = set()
    for value in _values(headers, name):
        out.update(part.strip().lower() for part in value.split(b","))
    return out


def is_websocket_upgrade(headers: Iterable[tuple[bytes, bytes]]) -> bool:
    """True when the request asks to leave HTTP (``Connection: Upgrade``)."""
    materials = list(headers)
    if b"websocket" not in _tokens(materials, b"upgrade"):
        return False
    return b"upgrade" in _tokens(materials, b"connection")


def parse_handshake(
    method: bytes, http_version: str, headers: Iterable[tuple[bytes, bytes]]
) -> Handshake:
    """Validate the handshake and return what the session needs.

    Every failure carries the status the client should see, because the
    difference between 400, 404 and 426 is the difference between "fix your
    code" and "upgrade your client".
    """
    materials = list(headers)
    if method != b"GET":
        raise HandshakeError(405, "WebSocket handshakes must use GET")
    if http_version != "1.1":
        # RFC 6455 requires HTTP/1.1: the upgrade dance does not exist in 1.0.
        raise HandshakeError(400, "WebSocket requires HTTP/1.1")

    versions = _tokens(materials, b"sec-websocket-version")
    if SUPPORTED_VERSION not in versions:
        raise HandshakeError(
            426,
            "unsupported WebSocket version",
            headers=[(b"sec-websocket-version", SUPPORTED_VERSION)],
        )

    keys = _values(materials, b"sec-websocket-key")
    if not keys:
        raise HandshakeError(400, "missing Sec-WebSocket-Key")
    if len(keys) > 1:
        raise HandshakeError(400, "multiple Sec-WebSocket-Key headers")
    key = keys[0].strip()
    try:
        raw = base64.b64decode(key, validate=True)
    except Exception:
        # binascii.Error is not the only failure mode of a hostile input.
        raise HandshakeError(400, "Sec-WebSocket-Key is not valid base64") from None
    if len(raw) != 16:
        raise HandshakeError(400, "Sec-WebSocket-Key must decode to 16 bytes")

    protocols: list[str] = []
    for value in _values(materials, b"sec-websocket-protocol"):
        for part in value.split(b","):
            name = part.strip().decode("latin-1")
            if name:
                protocols.append(name)
    return Handshake(key=key, subprotocols=tuple(protocols))


@dataclass(slots=True)
class SessionResult:
    """What the connection layer needs to log and account for a session."""

    accepted: bool = False
    #: 101 when the upgrade happened, otherwise the HTTP status that refused it.
    status: int = 101
    close_code: int = CLOSE_NO_STATUS
    reason: str = ""
    bytes_sent: int = 0
    messages_in: int = 0
    messages_out: int = 0


class _SessionClosed(Exception):
    """Internal: unwinds the application coroutine once the socket is gone."""


class WebSocketSession:
    """One accepted WebSocket connection, driven by the ASGI application.

    The session owns the transport from the 101 onwards: it decodes frames,
    answers pings, enforces the message limit and performs the close handshake.
    The application only ever sees ``scope``/``receive``/``send``.
    """

    def __init__(
        self,
        protocol,
        request: RequestStart,
        headers: HeaderList,
        mount: Any,
        handshake: Handshake,
        *,
        adapter: Any,
    ) -> None:
        self._protocol = protocol
        self._adapter = adapter
        #: A session outlives any single request, so it keeps the snapshot it
        #: started with: a reload must not change the limits of a live socket.
        self._config = protocol.config
        self._request = request
        self._mount = mount
        self._handshake = handshake

        self._reader = FrameReader(max_payload=self._config.ws_max_message_size)
        self._assembler = MessageAssembler(max_size=self._config.ws_max_message_size)
        self._inbox: asyncio.Queue[Message] = asyncio.Queue()
        self._connect_delivered = False
        self._disconnect: Message | None = None
        self._reading_paused = False

        self._accepted = False
        self._close_sent = False
        self._closed = False
        self._eof = False
        self._peer_close = asyncio.Event()
        self._result = SessionResult()
        self._ping_pending = False
        self._ping_sent_at = 0.0
        self._ping_task: asyncio.Task | None = None
        #: Frames that arrived before the application accepted. A client is
        #: supposed to wait for the 101, so this is only ever a few bytes - but
        #: buffering them beats either corrupting the handshake with a pong or
        #: silently dropping a message.
        self._pending = bytearray()
        self._pending_overflow = False

        self.scope: Scope = build_scope(
            protocol=protocol,
            request=request,
            headers=headers,
            kind="websocket",
            mount=mount,
            root_path=(
                mount.script_name if mount is not None else protocol.server.config.root_path
            ),
            extra={"subprotocols": list(handshake.subprotocols)},
        )

    # ---- lifecycle ------------------------------------------------------
    async def run(self) -> SessionResult:
        """Drive the application until the socket closes; never raises."""
        error: BaseException | None = None
        try:
            await self._adapter.handle_websocket(self.scope, self.receive, self.send)
        except (ClientDisconnected, _SessionClosed):
            pass
        except asyncio.CancelledError:
            raise
        except BaseException as exc:  # noqa: BLE001 - reported, not swallowed
            log.exception("websocket application raised")
            error = exc
        finally:
            if self._ping_task is not None:
                self._ping_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await self._ping_task
            await self._finish(error)
        return self._result

    def request_close(
        self, code: int = CLOSE_GOING_AWAY, reason: str = "server shutting down"
    ) -> None:
        """Ask the session to close now (worker drain, forced shutdown)."""
        if self._closed:
            return
        if self._accepted and not self._close_sent:
            self._send_close(code, reason)
        self._deliver_disconnect(code, reason)
        self._finalize()

    # ---- inbound bytes (called by the connection, on the loop) ----------
    def feed(self, data: bytes) -> None:
        if self._closed or not data:
            return
        if not self._accepted:
            # Nothing may be written back yet: a pong (or an echo) before the
            # 101 would be plain bytes in the middle of the handshake response.
            if len(self._pending) + len(data) > self._config.ws_max_message_size:
                self._pending_overflow = True
                return
            self._pending += data
            return
        try:
            frames = self._reader.feed(data)
        except FrameError as exc:
            self._fail(exc.code, exc.message)
            return
        for frame in frames:
            self._handle_frame(frame)
            if self._closed:
                return

    def feed_eof(self) -> None:
        """The transport is gone (peer closed, or we are tearing down)."""
        if self._eof:
            return
        self._eof = True
        self._peer_close.set()
        self._deliver_disconnect(CLOSE_ABNORMAL, "connection closed")
        self._closed = True

    # ---- ASGI surface ---------------------------------------------------
    async def receive(self) -> Message:
        if not self._connect_delivered:
            # ASGI always starts with this, before the application has decided
            # whether to accept; that is what lets an app reject with a status.
            self._connect_delivered = True
            return {"type": "websocket.connect"}
        if self._disconnect is not None:
            # Every later receive repeats the disconnect rather than blocking:
            # an application that loops on receive must not hang after close.
            return self._disconnect
        event = await self._inbox.get()
        if event is not self._disconnect and self._reading_paused:
            if self._inbox.qsize() < INBOX_LIMIT // 2:
                self._reading_paused = False
                self._protocol.resume_reading()
        return event

    async def send(self, message: Message) -> None:
        kind = message.get("type")
        if kind == "websocket.accept":
            self._accept(message)
            return
        if kind == "websocket.send":
            await self._send_data(message)
            return
        if kind == "websocket.close":
            await self._close_from_app(message)
            return
        raise AppProtocolError(f"unknown ASGI websocket message: {kind!r}")

    # ---- handshake ------------------------------------------------------
    def _accept(self, message: Message) -> None:
        if self._accepted:
            raise AppProtocolError("websocket.accept sent twice")
        if self._close_sent:
            raise AppProtocolError("websocket.accept after websocket.close")

        chosen = message.get("subprotocol")
        if chosen is not None:
            chosen = str(chosen)
            if chosen not in self._handshake.subprotocols:
                # Echoing an unoffered subprotocol would silently put the peer
                # in a protocol it did not ask for.
                raise AppProtocolError(
                    f"subprotocol {chosen!r} was not offered by the client"
                )

        headers: HeaderList = [
            (b"upgrade", b"websocket"),
            (b"connection", b"Upgrade"),
            (b"sec-websocket-accept", accept_key(self._handshake.key)),
        ]
        if chosen is not None:
            headers.append((b"sec-websocket-protocol", chosen.encode("latin-1")))
        for name, value in message.get("headers") or []:
            headers.append(_validated_header(name, value))

        parser = self._protocol.parser
        # Send the 101 through the parser: h11 only moves to SWITCHED_PROTOCOL
        # (and only then exposes the bytes it already read) when it framed the
        # response itself.
        data = parser.encode_informational(101, headers)
        parser.switch_protocol()
        self._write(data)
        self._accepted = True
        self._result.accepted = True

        interval = self._config.ws_ping_interval
        if interval and interval > 0:
            # Started here, not in run(): a ping sent before the 101 would be a
            # frame inside the HTTP response.
            self._ping_task = asyncio.get_running_loop().create_task(self._ping_loop())

        trailing = parser.take_trailing()
        if trailing:
            # A client that sent frames before reading the 101 - legal to send,
            # just unusual - must not lose them.
            self.feed(trailing)
        if self._pending:
            buffered = bytes(self._pending)
            self._pending.clear()
            self.feed(buffered)
        if self._pending_overflow:
            self._fail(CLOSE_TOO_BIG, "data before the handshake response exceeded the limit")

    # ---- frames ---------------------------------------------------------
    def _handle_frame(self, frame: Frame) -> None:
        if frame.opcode == OP_PING:
            self._write_quietly(encode(OP_PONG, frame.payload))
            return
        if frame.opcode == OP_PONG:
            self._ping_pending = False
            return
        if frame.opcode == OP_CLOSE:
            try:
                code, reason = decode_close(frame.payload)
            except FrameError as exc:
                self._fail(exc.code, exc.message)
                return
            self._peer_closed(code, reason)
            return
        try:
            message = self._assembler.add(frame)
        except FrameError as exc:
            self._fail(exc.code, exc.message)
            return
        if message is None:
            return
        opcode, payload = message
        if opcode == OP_TEXT:
            try:
                text = payload.decode("utf-8")
            except UnicodeDecodeError:
                # RFC 6455 §8.1: an invalid text frame fails the connection.
                self._fail(CLOSE_INVALID_DATA, "text message is not valid UTF-8")
                return
            event: Message = {"type": "websocket.receive", "text": text}
        else:
            event = {"type": "websocket.receive", "bytes": payload}
        self._result.messages_in += 1
        self._deliver(event)

    async def _send_data(self, message: Message) -> None:
        if not self._accepted:
            raise AppProtocolError("websocket.send before websocket.accept")
        if self._closed or self._close_sent:
            raise ClientDisconnected("websocket is closed")
        if message.get("bytes") is not None:
            opcode, payload = OP_BINARY, bytes(message["bytes"])
        elif message.get("text") is not None:
            opcode, payload = OP_TEXT, str(message["text"]).encode("utf-8")
        else:
            raise AppProtocolError("websocket.send needs 'bytes' or 'text'")
        await self._send_frame(opcode, payload)
        self._result.messages_out += 1

    async def _close_from_app(self, message: Message) -> None:
        code = int(message.get("code", CLOSE_NORMAL))
        reason = str(message.get("reason", ""))
        if not valid_close_code(code):
            raise AppProtocolError(f"close code {code} may not be sent on the wire")
        if not self._accepted:
            # ASGI: closing before accepting is a rejection, answered with 403.
            self._close_sent = True
            self._deliver_disconnect(code, reason)
            raise _SessionClosed()
        if not self._close_sent:
            self._send_close(code, reason)
        self._deliver_disconnect(code, reason)

    async def _send_frame(self, opcode: int, payload: bytes) -> None:
        data = encode(opcode, payload)
        self._write(data)
        await self._protocol.drain()

    def _write(self, data: bytes) -> None:
        self._protocol.write(data)
        self._result.bytes_sent += len(data)

    def _write_quietly(self, data: bytes) -> None:
        try:
            self._write(data)
        except ClientDisconnected:
            # A pong to a peer that already vanished needs no ceremony.
            self.feed_eof()

    def _send_close(self, code: int, reason: str) -> None:
        self._close_sent = True
        self._result.close_code = code
        self._result.reason = reason
        self._write_quietly(encode_close(code, reason))

    # ---- peer / error paths ---------------------------------------------
    def _peer_closed(self, code: int, reason: str) -> None:
        self._deliver_disconnect(code, reason)
        if not self._close_sent:
            # Echo the close; 1005 means "no status", which may not be sent.
            self._send_close(code if valid_close_code(code) else CLOSE_NORMAL, "")
        self._peer_close.set()
        self._finalize()

    def _fail(self, code: int, message: str) -> None:
        log.warning("websocket protocol error: %s", message)
        self._deliver_disconnect(code, message)
        if self._accepted and not self._close_sent:
            self._send_close(code, message[:120])
        self._finalize()

    def _deliver(self, event: Message) -> None:
        self._inbox.put_nowait(event)
        if not self._reading_paused and self._inbox.qsize() >= INBOX_LIMIT:
            # Stop reading the socket; the peer's TCP window is the cheapest
            # place to hold the backlog.
            self._reading_paused = True
            self._protocol.pause_reading()

    def _deliver_disconnect(self, code: int, reason: str) -> None:
        if self._disconnect is not None:
            return
        self._disconnect = {"type": "websocket.disconnect", "code": code, "reason": reason}
        if self._result.close_code == CLOSE_NO_STATUS:
            self._result.close_code = code
            self._result.reason = reason
        self._inbox.put_nowait(self._disconnect)

    def _finalize(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._protocol.close()

    # ---- teardown -------------------------------------------------------
    async def _finish(self, error: BaseException | None) -> None:
        """Send the last frame, then close the socket exactly once."""
        if not self._accepted:
            # Nothing has been written, so a plain HTTP answer is still possible
            # and is much more useful to the client than a dropped socket.
            status, body = (
                (500, b"Internal Server Error")
                if error is not None
                else (403, b"WebSocket connection rejected")
            )
            self._result.status = status
            self._write_quietly(_http_response(status, body))
            self._closed = True
            self._protocol.close()
            return

        if error is not None and not self._close_sent:
            self._send_close(CLOSE_INTERNAL, "internal error")
        elif not self._close_sent and not self._closed:
            self._send_close(CLOSE_NORMAL, "")

        if not self._closed and not self._eof:
            # Wait for the peer's close before dropping TCP: closing with
            # unread input makes the kernel send RST, which can destroy the
            # close frame the peer has not read yet.
            timeout = self._config.ws_close_timeout
            if timeout and timeout > 0:
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(self._peer_close.wait(), timeout)
        self._finalize()

    # ---- keepalive ------------------------------------------------------
    async def _ping_loop(self) -> None:
        config = self._config
        interval = config.ws_ping_interval
        timeout = config.ws_ping_timeout
        loop = asyncio.get_running_loop()
        while not self._closed:
            await asyncio.sleep(interval)
            if self._closed:
                return
            if self._ping_pending:
                if loop.time() - self._ping_sent_at >= timeout:
                    # An idle TCP connection behind a NAT can be dead for hours
                    # before a write fails; the pong is the only real liveness
                    # signal.
                    self._fail(CLOSE_INTERNAL, f"no pong within {timeout:.0f}s")
                    return
                continue
            self._ping_pending = True
            self._ping_sent_at = loop.time()
            try:
                await self._send_frame(OP_PING, b"")
            except ClientDisconnected:
                return


def _validated_header(name: Any, value: Any) -> tuple[bytes, bytes]:
    """Validate an application-supplied handshake header.

    Same rule as HTTP responses: a header must not be able to inject a line
    break into the 101 and desynchronise everything after it.
    """
    if isinstance(name, str):
        name = name.encode("latin-1")
    if isinstance(value, str):
        value = value.encode("latin-1")
    if not isinstance(name, bytes) or not isinstance(value, bytes):
        raise AppProtocolError("websocket.accept headers must be bytes")
    if not name or any(byte <= 0x20 or byte >= 0x7F for byte in name):
        raise AppProtocolError(f"invalid handshake header name: {name!r}")
    if b"\r" in value or b"\n" in value or b"\x00" in value:
        raise AppProtocolError(f"invalid handshake header value for {name!r}")
    if name.lower() in (b"upgrade", b"connection", b"sec-websocket-accept"):
        # Those three are the handshake itself; an application overwriting them
        # would either break the upgrade or spoof the acceptance proof.
        raise AppProtocolError(f"{name!r} is set by the server, not the application")
    return name.lower(), value


def _http_response(status: int, body: bytes) -> bytes:
    from keel.protocol.errors import reason_phrase

    head = b"HTTP/1.1 %d %s\r\n" % (status, reason_phrase(status))
    head += b"content-type: text/plain; charset=utf-8\r\n"
    head += b"content-length: %d\r\n" % len(body)
    head += b"connection: close\r\n\r\n"
    return head + body
