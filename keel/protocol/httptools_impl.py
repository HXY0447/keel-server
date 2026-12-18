"""httptools (llhttp) backend.

httptools is a *push* parser: it calls you back as it consumes bytes. The
connection layer is *pull* based (``next_event()`` until ``NEED_DATA``), because
that is the only shape that can be suspended by ``await`` in the middle of a
request body. This module is the seam between the two: callbacks append events to
a queue, ``next_event()`` pops them.

That inversion has three consequences worth knowing before reading the code:

* **Everything a message needs is snapshotted at callback time.** With pipelining
  one ``feed_data`` can produce the events of several messages; reading a "current
  message" mutable later would attribute the next request's headers to this one.
* **A callback cannot raise usefully.** httptools wraps callback exceptions in
  ``HttpParserCallbackError`` and aborts parsing; a limit violation therefore sets
  ``_pending_error`` and raises a private ``_Abort`` that ``feed_data`` turns into
  a ``ParseError`` event.
* **Flow control is ours.** h11 returns ``PAUSED`` when its buffer fills; here
  ``PAUSED`` means "the message ended and nothing is queued", which is the only
  place the connection may recycle the parser.

The write side is :class:`~keel.protocol.framer.ResponseFramer`, which reproduces
h11's framing decisions so that ``--parser h11`` and ``--parser httptools`` emit
the same bytes for the same response (there is a differential test for that).
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any

try:  # pragma: no cover - exercised through create_parser()'s policy
    from httptools import (
        HttpParserCallbackError,
        HttpParserError,
        HttpParserInvalidMethodError,
        HttpParserInvalidURLError,
        HttpParserUpgrade,
        HttpRequestParser,
    )
except ImportError:  # pragma: no cover - only reachable if called directly
    raise ImportError(
        "the httptools parser backend requires the 'httptools' package"
    ) from None

from keel._typing import HeaderList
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
from keel.protocol.framer import ResponseFramer
from keel.protocol.parser import HTTPParser

#: Tell llhttp to stop after a protocol switch (101/Upgrade); keel does not
#: implement any protocol above HTTP/1.1, so the app answers and the connection
#: closes.
_UPGRADE_STOP = 2


class _Abort(Exception):
    """Raised inside a callback to stop parsing; never escapes feed_data."""


@dataclass
class _Message:
    """Per-message accumulation, reset in ``on_message_begin``."""

    url: bytes = b""
    headers: HeaderList = field(default_factory=list)
    header_bytes: int = 0
    body_bytes: int = 0
    started: bool = False
    complete: bool = False
    keep_alive: bool = True
    method: bytes = b""
    http_version: str = "1.1"
    expect_continue: bool = False


class HttptoolsParser(HTTPParser):
    def __init__(
        self,
        *,
        max_request_line: int = 8192,
        max_header_count: int = 100,
        max_header_size: int = 16384,
        max_body_size: int | None = None,
        **_: Any,  # accepts and ignores h11-specific knobs
    ) -> None:
        self._events: deque[Any] = deque()
        self._message = _Message()
        self._framer = ResponseFramer()
        self._parser = HttpRequestParser(self)
        self._max_request_line = max_request_line
        self._max_header_count = max_header_count
        self._max_header_size = max_header_size
        self._max_body_size = max_body_size
        self._errored = False
        self._eof = False
        self._upgraded = False
        self._trailing = b""
        #: (ParseError, clear_queued_events) raised from inside a callback.
        self._pending_error: ParseError | None = None
        self._clear_on_fail = True
        #: Where the current message's events start in ``_events``: a limit
        #: failure truncates back to here instead of clearing the queue, which
        #: may still hold events of an earlier pipelined request.
        self._message_start = 0
        #: (keep_alive, head_request, http_version) for the response being written.
        self._context: tuple[bool, bool, str] = (True, False, "1.1")

    # ---- inbound -------------------------------------------------------
    def feed_data(self, data: bytes) -> None:
        if self._errored or self._upgraded:
            # After a 101 the bytes belong to the frame decoder; parsing them as
            # HTTP would at best produce a confusing error.
            return
        if not data:
            # An empty feed is the connection's way of saying "the peer closed".
            self._on_eof()
            return
        try:
            self._parser.feed_data(data)
        except HttpParserUpgrade as upgrade:
            # httptools supplies the offset into this feed, even for a
            # handshake split across multiple feeds.
            self._upgraded = True
            if upgrade.args and isinstance(upgrade.args[0], int):
                self._trailing = bytes(data[upgrade.args[0]:])
        except HttpParserCallbackError as exc:
            if self._pending_error is not None:
                error, clear = self._pending_error, self._clear_on_fail
                self._pending_error, self._clear_on_fail = None, True
                self._fail(error, clear=clear)
            else:  # pragma: no cover - a callback bug, not a client bug
                self._fail(ParseError("internal", str(exc), 500))
        except (HttpParserInvalidMethodError, HttpParserInvalidURLError) as exc:
            self._fail(ParseError("bad_request_line", str(exc), 400))
        except HttpParserError as exc:
            self._fail(_map_error(exc))
        except Exception as exc:  # pragma: no cover - defensive
            self._fail(ParseError("internal", str(exc), 400))

    def next_event(self) -> Any:
        if self._events:
            return self._events.popleft()
        if self._errored:
            return NEED_DATA
        if self._message.complete:
            # A message boundary with nothing queued: the connection decides
            # whether the parser may be recycled for the next request.
            return PAUSED
        return NEED_DATA

    # ---- parser callbacks (httptools protocol) --------------------------
    def on_message_begin(self) -> None:
        self._message = _Message(started=True)
        self._message_start = len(self._events)

    def on_url(self, url: bytes) -> None:
        # llhttp may hand the target over in pieces (it is not null-terminated
        # until headers complete), so accumulate.
        message = self._message
        if len(message.url) + len(url) > self._max_request_line:
            self._raise(ParseError("uri_too_long", "request target exceeds limit", 414))
        self._message.url += url

    def on_header(self, name: bytes, value: bytes) -> None:
        message = self._message
        message.header_bytes += len(name) + len(value)
        if len(message.headers) >= self._max_header_count:
            self._raise(ParseError("too_many_headers", "header count exceeds limit", 431))
        if message.header_bytes > self._max_header_size:
            self._raise(ParseError("headers_too_large", "header block exceeds limit", 431))
        # ASGI requires lowercased header names, h11 delivers them that way, and
        # llhttp preserves whatever case the client sent - so normalize here and
        # the rest of the server never has to care which parser is in use.
        message.headers.append((bytes(name).lower(), bytes(value)))

    def on_headers_complete(self) -> int:
        message = self._message
        message.method = self._parser.get_method() or b""
        version = self._parser.get_http_version()
        message.http_version = version or "1.1"
        message.keep_alive = bool(self._parser.should_keep_alive())
        message.expect_continue = any(
            name.lower() == b"expect" and value.strip().lower() == b"100-continue"
            for name, value in message.headers
        )

        if len(message.url) > self._max_request_line:
            self._raise(ParseError("uri_too_long", "request target exceeds limit", 414))

        violation = _framing_violation(message)
        if violation is not None:
            self._raise(violation)

        if message.http_version != "1.0" and not any(
            name == b"host" for name, _ in message.headers
        ):
            # HTTP/1.1 requires Host (RFC 9112 §3.2) and h11 rejects a request
            # without it; llhttp is lenient, so the check lives here.
            self._raise(ParseError("protocol_error", "missing mandatory Host header", 400))

        # Snapshot the message into the queue: later callbacks may already
        # belong to the next request on a pipelined connection.
        self._events.append(RequestStart(message.method, message.url, message.http_version))
        for name, value in message.headers:
            self._events.append(Header(name, value))
        self._events.append(HeadersComplete(message.keep_alive, message.expect_continue))
        return 0

    def on_body(self, body: bytes) -> None:
        message = self._message
        message.body_bytes += len(body)
        if self._max_body_size is not None and message.body_bytes > self._max_body_size:
            # Keep the chunks already delivered: h11 reports this error at the
            # offending chunk too, and the application may already have read
            # (and answered) part of the body.
            self._raise(
                ParseError("body_too_large", "request body exceeds limit", 413),
                clear=False,
            )
        self._events.append(BodyChunk(bytes(body)))

    def on_message_complete(self) -> None:
        self._message.complete = True
        self._events.append(BodyComplete())

    # ---- cycle ---------------------------------------------------------
    def can_recycle(self) -> bool:
        if self._upgraded:
            # A PAUSED at the upgrade boundary is the end of HTTP on this
            # connection, not a reusable keep-alive cycle.
            return False
        return self._message.complete and self._message.keep_alive

    def start_next_cycle(self) -> None:
        keep_alive = self._message.keep_alive
        # The next message may already be queued (pipelining), so only the
        # bookkeeping is reset here; ``on_message_begin`` does the rest.
        self._message = _Message(started=False, keep_alive=keep_alive)

    # ---- outbound ------------------------------------------------------
    def set_response_context(
        self, *, keep_alive: bool, head_request: bool, http_version: str
    ) -> None:
        """Told by the writer: the framing depends on the *request*, not the
        parser's idea of "current message" (which may already be the next one
        on a pipelined connection)."""
        self._context = (keep_alive, head_request, http_version)

    def encode_response(self, status: int, headers: HeaderList) -> bytes:
        keep_alive, head_request, http_version = self._context
        self._framer.reset()
        return self._framer.encode_response(
            status,
            headers,
            keep_alive=keep_alive,
            head_request=head_request,
            http_version=http_version,
        )

    def encode_body(self, data: bytes) -> bytes:
        return self._framer.encode_body(data)

    def encode_end(self) -> bytes:
        return self._framer.encode_end()

    def encode_informational(self, status: int, headers: HeaderList) -> bytes:
        return self._framer.encode_informational(status, headers)

    # ---- protocol switch -----------------------------------------------
    def switch_protocol(self) -> None:
        """Stop parsing: the connection is no longer HTTP.

        llhttp pauses at the upgrade boundary on its own (``HttpParserUpgrade``),
        but a later ``feed_data`` would happily resume on the new bytes, so the
        flag makes every subsequent feed a no-op.
        """
        self._upgraded = True
        self._events.clear()

    def take_trailing(self) -> bytes:
        data, self._trailing = self._trailing, b""
        return data

    # ---- internals -----------------------------------------------------
    def _raise(self, error: ParseError, *, clear: bool = True) -> None:
        self._pending_error = error
        self._clear_on_fail = clear
        raise _Abort()

    def _fail(self, error: ParseError, *, clear: bool = True) -> None:
        self._errored = True
        if clear:
            # The request never became valid: drop whatever this message queued
            # so the connection reports one error instead of a partial request.
            # Events of earlier messages (pipelining) are left untouched.
            while len(self._events) > self._message_start:
                self._events.pop()
        self._events.append(error)

    def _on_eof(self) -> None:
        if self._eof:
            return
        self._eof = True
        if self._errored or self._upgraded:
            return
        if self._message.started and not self._message.complete:
            self._fail(
                ParseError("incomplete", "connection closed mid-message", 400)
            )
            return
        self._events.append(ConnectionClosed())


def _framing_violation(message: _Message) -> ParseError | None:
    """Reject the framing ambiguities h11 rejects (request smuggling)."""
    has_te = False
    lengths: list[bytes] = []
    for name, value in message.headers:
        lowered = name.lower()
        if lowered == b"transfer-encoding":
            has_te = True
            if message.http_version == "1.0":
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


def _map_error(exc: Exception) -> ParseError:
    """llhttp's messages are terse but stable enough to classify."""
    message = str(exc)
    lowered = message.lower()
    if "header" in lowered and "long" in lowered:
        return ParseError("headers_too_large", message, 431)
    if "url" in lowered and "long" in lowered:
        return ParseError("uri_too_long", message, 414)
    if "version" in lowered:
        return ParseError("bad_version", message, 400)
    return ParseError("protocol_error", message, 400)
