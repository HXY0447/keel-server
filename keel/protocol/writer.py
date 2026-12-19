"""Response writer: framing, header hygiene, backpressure.

The writer owns three policies that applications should not have to think
about: mandatory headers (``date``/``server``), connection-close signalling
during drain, and HEAD body suppression.
"""

from __future__ import annotations

import asyncio
import sys
import time
from email.utils import formatdate

import h11

from keel._typing import HeaderList
from keel.errors import ClientDisconnected
from keel.protocol.framer import FramingError
from keel.log import get_logger

log = get_logger("protocol.writer")

_HIGH_WATERMARK = 64 * 1024
_HEADER_NAME_OK = frozenset(
    b"!#$%&'*+-.^_`|~0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
)

_date_cache: tuple[int, bytes] = (0, b"")


def http_date() -> bytes:
    global _date_cache
    now = int(time.time())
    if _date_cache[0] != now:
        _date_cache = (now, formatdate(now, usegmt=True).encode("ascii"))
    return _date_cache[1]


class ResponseWriter:
    __slots__ = (
        "status",
        "headers",
        "headers_sent",
        "finished",
        "bytes_sent",
        "content_length",
        "head_request",
        "_protocol",
        "_pending_head",
    )

    def __init__(self, protocol, *, head_request: bool) -> None:
        self._protocol = protocol
        self._pending_head = b""
        self.head_request = head_request
        self.status: int = 0
        self.headers: HeaderList = []
        self.headers_sent = False
        self.finished = False
        self.bytes_sent = 0
        self.content_length: int | None = None

    # ------------------------------------------------------------------
    def write_head(self, status: int, headers: HeaderList) -> None:
        if self.headers_sent:
            raise RuntimeError("response head already sent")
        if not 200 <= status <= 599:
            raise ValueError(f"invalid response status: {status}")

        prepared = _prepare_headers(headers, self._protocol)
        for name, value in prepared:
            _validate_header(name, value)
            if name.lower() == b"content-length":
                self.content_length = int(value)

        # A length on a 304 describes the selected representation. Like
        # HEAD, there is no response body to count or delimit.
        body_allowed = not self.head_request and status not in (204, 304)
        if body_allowed and self._protocol.http_version == "1.0" and self.content_length is None:
            # HTTP/1.0 cannot delimit a stream with chunked encoding.
            self._protocol.close_after_response()
            prepared = [
                (name, value) for name, value in prepared
                if name.lower() not in (b"connection", b"transfer-encoding")
            ]
            prepared.append((b"connection", b"close"))

        self.status = status
        self.headers = prepared
        self.headers_sent = True
        parser = self._protocol.parser
        try:
            # Framing depends on the request, and a callback parser cannot read
            # that off its own state (pipelining moves it forward early).
            parser.set_response_context(
                keep_alive=self._protocol.keep_alive,
                head_request=self.head_request,
                http_version=self._protocol.http_version,
            )
            data = parser.encode_response(status, prepared)
        except (h11.LocalProtocolError, FramingError) as exc:
            # The application asked for an impossible response (e.g. both
            # content-length and transfer-encoding). We cannot recover the
            # framing state, so the only honest action is to drop the
            # connection rather than emit a malformed message.
            log.error("cannot encode response head: %s", exc)
            self._protocol.abort()
            raise
        # On Windows two small writes mean two overlapped sends and two IOCP
        # completions. Combine a small fixed-length body with its head if it
        # arrives in the same loop turn. Never wait on the app for a flush.
        if (
            sys.platform == "win32"
            and body_allowed
            and self.content_length is not None
            and 0 < self.content_length <= _HIGH_WATERMARK
        ):
            self._pending_head = data
            asyncio.get_running_loop().call_soon(self._flush_head)
        else:
            self._protocol.write(data)

    def _flush_head(self) -> None:
        if self._pending_head:
            head, self._pending_head = self._pending_head, b""
            try:
                self._protocol.write(head)
            except ClientDisconnected:
                # A deferred write can race with connection_lost.
                pass

    async def write_body(self, data: bytes, *, more: bool = True) -> None:
        if self.finished:
            raise RuntimeError("response already finished")
        if not self.headers_sent:
            self.write_head(200, [])
        if data:
            if not self.head_request:
                try:
                    chunk = self._protocol.parser.encode_body(data)
                except (h11.LocalProtocolError, FramingError) as exc:
                    log.error("cannot encode response body: %s", exc)
                    self._protocol.abort()
                    raise
                if self._pending_head and len(chunk) <= _HIGH_WATERMARK:
                    chunk = self._pending_head + chunk
                    self._pending_head = b""
                elif self._pending_head:
                    self._flush_head()
                self._protocol.write(chunk)
                if chunk:
                    self.bytes_sent += len(data)
                await self._protocol.drain()
        elif self._pending_head:
            self._flush_head()
        if not more:
            await self.finish()

    def write_continue(self) -> None:
        if self.headers_sent:
            return
        self._protocol.write(self._protocol.parser.encode_informational(100, []))

    async def finish(self) -> None:
        if self.finished:
            return
        if not self.headers_sent:
            self.write_head(500, [(b"content-type", b"text/plain; charset=utf-8")])
            await self.write_body(b"Internal Server Error", more=False)
            return
        self.finished = True
        if (
            self.content_length is not None
            and not self.head_request
            and self.status != 304
            and self.bytes_sent != self.content_length
        ):
            log.error(
                "response body length mismatch: declared %d, sent %d",
                self.content_length,
                self.bytes_sent,
            )
            self._protocol.abort()
            return
        try:
            self._protocol.write(self._protocol.parser.encode_end())
            await self._protocol.drain()
        except ClientDisconnected:
            # The peer left first; there is nobody to finish the message for.
            return
        except (h11.LocalProtocolError, FramingError) as exc:
            log.error("cannot finish response: %s", exc)
            self._protocol.abort()
            return

    def abort(self) -> None:
        self._protocol.abort()


def _prepare_headers(headers: HeaderList, protocol) -> HeaderList:
    out: HeaderList = []
    have_date = have_server = have_connection = False
    config = protocol.config
    for name, value in headers:
        if isinstance(name, str):
            name = name.encode("latin-1")
        if isinstance(value, str):
            value = value.encode("latin-1")
        lowered = name.lower()
        if lowered == b"date":
            have_date = True
        elif lowered == b"server":
            have_server = True
        elif lowered == b"connection":
            have_connection = True
        out.append((name, value))
    if not have_date:
        out.append((b"date", http_date()))
    if not have_server and config.server_header:
        out.append((b"server", config.server_header.encode("latin-1")))
    if not protocol.keep_alive and not have_connection:
        # HTTP/1.0 clients do not understand "close", but h11 handles the
        # framing-level close for them; sending it is harmless for 1.1.
        out.append((b"connection", b"close"))
    return out


def _validate_header(name: bytes, value: bytes) -> None:
    if not name or any(byte not in _HEADER_NAME_OK for byte in name):
        raise ValueError(f"invalid header name: {name!r}")
    if b"\r" in value or b"\n" in value or b"\x00" in value:
        raise ValueError(f"invalid header value for {name!r}")
