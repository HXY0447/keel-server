"""h11-backed HTTP/1.1 connection state machine."""

from __future__ import annotations

from collections import deque
from typing import Any

import h11

from keel._typing import HeaderList
from keel.protocol.errors import reason_phrase as _reason
from keel.protocol.events import (
    NEED_DATA,
    PAUSED,
    BodyChunk,
    BodyComplete,
    ConnectionClosed,
    Header,
    HeadersComplete,
    ParseError,
    RequestStart,
)
from keel.protocol.parser import HTTPParser

_CONNECTION_TOKENS_CLOSE = {b"close"}


class H11Parser(HTTPParser):
    def __init__(
        self,
        *,
        max_incomplete_event_size: int = 16384,
        max_request_line: int = 8192,
        max_header_count: int = 100,
        max_header_size: int = 16384,
        max_body_size: int | None = None,
    ) -> None:
        self._conn = h11.Connection(h11.SERVER, max_incomplete_event_size=max_incomplete_event_size)
        self._pending: deque[Any] = deque()
        self._max_request_line = max_request_line
        self._max_header_count = max_header_count
        self._max_header_size = max_header_size
        self._max_body_size = max_body_size
        self._body_seen = 0
        self._errored = False

    # ---- inbound -------------------------------------------------------
    def feed_data(self, data: bytes) -> None:
        if self._errored:
            return
        try:
            self._conn.receive_data(data)
        except h11.RemoteProtocolError as exc:
            self._errored = True
            self._pending.append(_to_parse_error(exc))
        except Exception as exc:  # h11 can raise on state misuse; never leak it
            self._errored = True
            self._pending.append(ParseError("internal", str(exc), 400))

    def next_event(self) -> Any:
        if self._pending:
            return self._pending.popleft()
        if self._errored:
            return NEED_DATA
        try:
            event = self._conn.next_event()
        except h11.RemoteProtocolError as exc:
            self._errored = True
            return _to_parse_error(exc)

        if event is h11.NEED_DATA:
            return NEED_DATA
        if event is h11.PAUSED:
            return PAUSED

        if isinstance(event, h11.Request):
            return self._on_request(event)
        if isinstance(event, h11.Data):
            self._body_seen += len(event.data)
            if self._max_body_size is not None and self._body_seen > self._max_body_size:
                self._errored = True
                return ParseError("body_too_large", "request body exceeds limit", 413)
            return BodyChunk(bytes(event.data))
        if isinstance(event, h11.EndOfMessage):
            return BodyComplete()
        if isinstance(event, h11.ConnectionClosed):
            return ConnectionClosed()
        self._errored = True
        return ParseError("unexpected_event", f"unexpected {type(event).__name__}", 400)

    def _on_request(self, event: h11.Request) -> RequestStart:
        if len(event.target) > self._max_request_line:
            self._errored = True
            return ParseError("uri_too_long", "request target exceeds limit", 414)
        if len(event.headers) > self._max_header_count:
            self._errored = True
            return ParseError("too_many_headers", "header count exceeds limit", 431)
        total = sum(len(k) + len(v) for k, v in event.headers)
        if total > self._max_header_size:
            self._errored = True
            return ParseError("headers_too_large", "header block exceeds limit", 431)

        # h11 accepts Content-Length + Transfer-Encoding and picks one framing.
        # Behind a proxy that picks the other one, that is request smuggling, so
        # it has to be rejected before the message reaches the application.
        framing_error = _framing_violation(event)
        if framing_error is not None:
            self._errored = True
            return framing_error

        keep_alive = _keeps_alive(event)
        expect_continue = any(
            k == b"expect" and v.strip().lower() == b"100-continue" for k, v in event.headers
        )
        self._pending.extend(Header(k, v) for k, v in event.headers)
        self._pending.append(HeadersComplete(keep_alive, expect_continue))
        return RequestStart(event.method, event.target, event.http_version.decode("ascii", "replace"))

    # ---- cycle ---------------------------------------------------------
    def can_recycle(self) -> bool:
        return self._conn.our_state is h11.DONE and self._conn.their_state is h11.DONE

    def start_next_cycle(self) -> None:
        self._conn.start_next_cycle()
        self._body_seen = 0

    # ---- outbound ------------------------------------------------------
    def encode_response(self, status: int, headers: HeaderList) -> bytes:
        return self._conn.send(
            h11.Response(
                status_code=status,
                headers=headers,
                reason=_reason(status),
                http_version="1.1",
            )
        )

    def encode_body(self, data: bytes) -> bytes:
        return self._conn.send(h11.Data(data=data))

    def encode_end(self) -> bytes:
        return self._conn.send(h11.EndOfMessage())

    def encode_informational(self, status: int, headers: HeaderList) -> bytes:
        return self._conn.send(
            h11.InformationalResponse(status_code=status, headers=headers, reason=_reason(status))
        )

    # ---- protocol switch -----------------------------------------------
    def switch_protocol(self) -> None:
        """Nothing to do: sending the 101 already moved h11 to SWITCHED_PROTOCOL.

        The queued header/body events belonged to the HTTP message we just left,
        so they are dropped rather than handed to the frame decoder.
        """
        self._pending.clear()

    def take_trailing(self) -> bytes:
        # h11 keeps whatever it read past the request in its receive buffer and
        # exposes it once the switch is acknowledged - the reason a client may
        # legally pipeline its first frames with the handshake.
        data, _closed = self._conn.trailing_data
        return data


def _framing_violation(event: h11.Request) -> ParseError | None:
    has_te = False
    lengths: list[bytes] = []
    for name, value in event.headers:
        lowered = name.lower()
        if lowered == b"transfer-encoding":
            has_te = True
            if event.http_version == b"1.0":
                return ParseError("smuggling", "Transfer-Encoding on HTTP/1.0", 400)
            if not value.strip().lower().endswith(b"chunked"):
                return ParseError("bad_transfer_encoding", "chunked must be final", 400)
        elif lowered == b"content-length":
            lengths.append(value.strip())
    if has_te and lengths:
        return ParseError("smuggling", "Content-Length with Transfer-Encoding", 400)
    if len(set(lengths)) > 1:
        return ParseError("smuggling", "conflicting Content-Length headers", 400)
    return None


def _keeps_alive(event: h11.Request) -> bool:
    tokens: set[bytes] = set()
    for name, value in event.headers:
        if name.lower() == b"connection":
            tokens.update(t.strip().lower() for t in value.split(b","))
    if event.http_version == b"1.0":
        return b"keep-alive" in tokens
    return not (tokens & _CONNECTION_TOKENS_CLOSE)


def _to_parse_error(exc: h11.RemoteProtocolError) -> ParseError:
    status = getattr(exc, "error_status_hint", 400) or 400
    message = str(exc)
    kind = "protocol_error"
    lowered = message.lower()
    if "buffer too long" in lowered:
        kind, status = "headers_too_large", 431
    elif "content-length" in lowered and "transfer-encoding" in lowered:
        kind, status = "smuggling", 400
    elif "request line" in lowered or "target" in lowered:
        kind, status = "bad_request_line", 400
    return ParseError(kind, message, status)
