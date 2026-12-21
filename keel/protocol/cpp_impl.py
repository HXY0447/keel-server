"""Adapt the native, one-event-at-a-time HTTP/1.1 parser to Keel."""

from __future__ import annotations

from collections import deque
from typing import Any

from keel.protocol.cpp import Error, Limits, Parser, State, error_message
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
from keel.protocol.parser import FramedParser

_ERRORS = {
    Error.STORAGE_EXHAUSTED: ("internal", 500),
    Error.UNEXPECTED_EOF: ("incomplete", 400),
    Error.INVALID_START_LINE: ("bad_request_line", 400),
    Error.INVALID_METHOD: ("bad_request_line", 400),
    Error.INVALID_TARGET: ("bad_request_line", 400),
    Error.UNSUPPORTED_VERSION: ("bad_version", 400),
    Error.CONFLICTING_FRAMING: ("smuggling", 400),
    Error.UNSUPPORTED_TRANSFER_ENCODING: ("bad_transfer_encoding", 400),
    Error.HEAD_TOO_LARGE: ("headers_too_large", 431),
    Error.URL_TOO_LONG: ("uri_too_long", 414),
    Error.FIELD_TOO_LONG: ("headers_too_large", 431),
    Error.TOO_MANY_HEADERS: ("too_many_headers", 431),
    Error.BODY_TOO_LARGE: ("body_too_large", 413),
    Error.CHUNK_OVERHEAD_TOO_LARGE: ("body_too_large", 413),
    Error.TRAILERS_TOO_LARGE: ("headers_too_large", 431),
    Error.TOO_MANY_TRAILERS: ("too_many_headers", 431),
}


class CppParser(FramedParser):
    def __init__(
        self,
        *,
        max_request_line: int = 8192,
        max_header_count: int = 100,
        max_header_size: int = 16384,
        max_body_size: int | None = None,
    ) -> None:
        super().__init__()
        # Native limits include wire syntax. Allow space for the request line,
        # ": " and CRLF per field, then enforce Keel's name + value budget.
        head_limit = max_request_line + 32 + max_header_size + 4 * max_header_count
        limits = Limits(
            max_head_bytes=head_limit,
            max_url_bytes=max_request_line,
            max_headers=max_header_count,
            max_field_bytes=head_limit,
            max_body_bytes=(1 << 64) - 1 if max_body_size is None else max_body_size,
        )
        self._parser = Parser(limits=limits)
        self._max_header_size = max_header_size
        self._input: deque[bytes | memoryview] = deque()
        self._pending: deque[Header | HeadersComplete] = deque()
        self._started = False
        self._complete = False
        self._keep_alive = False
        self._eof = False
        self._stopped = False

    def feed_data(self, data: bytes) -> None:
        if self._stopped or self._eof:
            return
        if data:
            self._input.append(data)
        else:
            self._eof = True

    def next_event(self) -> Any:
        if self._pending:
            return self._pending.popleft()
        if self._stopped:
            return NEED_DATA
        if self._complete:
            return PAUSED

        while True:
            # Even with no remaining bytes a head or final body chunk can be
            # followed by COMPLETE. Keep the suffix for the next cycle/upgrade.
            data = self._input.popleft() if self._input else b""
            if data:
                self._started = True
            state, consumed = self._parser.feed(data)
            if consumed < len(data):
                self._input.appendleft(memoryview(data)[consumed:])

            if state is State.NEED_MORE:
                if self._input:
                    continue
                if not self._eof:
                    return NEED_DATA
                if not self._started:
                    self._stopped = True
                    return ConnectionClosed()
                state = self._parser.finish().state

            if state is State.HEAD_COMPLETE:
                return self._on_head()
            if state is State.BODY_CHUNK:
                return BodyChunk(bytes(self._parser.body))
            if state is State.TRAILERS:
                # Validated separately by C++. Keel has no trailer event.
                continue
            if state is State.COMPLETE:
                self._complete = True
                return BodyComplete()
            return self._fail(self._parser.error)

    def _on_head(self) -> RequestStart | ParseError:
        head = self._parser.head
        assert head is not None  # HEAD_COMPLETE publishes a validated head.
        headers = self._parser.headers
        if sum(len(k) + len(v) for k, v in headers) > self._max_header_size:
            return self._fail(Error.HEAD_TOO_LARGE)
        self._keep_alive = head.keep_alive
        expect = False
        for name, value in headers:
            name = name.lower()
            if name == b"expect" and value.lower() == b"100-continue":
                expect = True
            self._pending.append(Header(name, value))
        self._pending.append(HeadersComplete(head.keep_alive, expect))
        return RequestStart(head.method, head.url, "1.1")

    def _fail(self, error: Error) -> ParseError:
        self._stopped = True
        self._input.clear()
        kind, status = _ERRORS.get(error, ("protocol_error", 400))
        return ParseError(kind, error_message(error), status)

    def can_recycle(self) -> bool:
        return self._complete and self._keep_alive and not self._stopped

    def start_next_cycle(self) -> None:
        if not self.can_recycle():
            raise RuntimeError("cannot recycle HTTP parser")
        self._parser.reset()
        self._started = self._complete = self._keep_alive = False

    def switch_protocol(self) -> None:
        self._stopped = True
        self._pending.clear()

    def take_trailing(self) -> bytes:
        data = b"".join(self._input)
        self._input.clear()
        return data
