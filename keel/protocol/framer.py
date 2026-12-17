"""Response framing without a connection state machine.

h11 does two jobs: it parses bytes *and* it frames responses. When the parser is
httptools there is no state machine left to ask, so the write side needs its own
framer. This module is that, and it deliberately reproduces h11's decisions,
because "the same request produces the same bytes regardless of `--parser`" is
the only property that makes the two implementations interchangeable.

The rules (verified against h11 0.16 byte for byte, see
``tests/test_httptools_parser.py``):

| case | head | body |
|---|---|---|
| status has a body, ``Content-Length`` set | as given | raw |
| same, no ``Content-Length``, HTTP/1.1 | ``Transfer-Encoding: chunked`` added | chunked |
| same, no ``Content-Length``, HTTP/1.0 | as given | raw, connection closes |
| ``204`` / ``304`` / ``1xx`` | as given, no framing added | none |
| application sent ``Transfer-Encoding`` | ``Content-Length`` is dropped | chunked |
| ``HEAD`` | framing computed as usual, body suppressed | none |

Two consequences worth stating: a chunked ``HEAD`` response still advertises
``Transfer-Encoding: chunked`` (h11 does), and a status that cannot carry a body
never gets a ``Content-Length`` invented for it.
"""

from __future__ import annotations

from keel._typing import HeaderList
from keel.protocol.errors import reason_phrase

__all__ = ["FramingError", "ResponseFramer"]

#: Statuses whose responses never carry a body (RFC 9110 §6.4.1).
_NO_BODY_STATUS = frozenset({204, 304})


class FramingError(Exception):
    """The response cannot be framed. The connection must be dropped."""


class ResponseFramer:
    __slots__ = ("_chunked", "_suppress_body", "_started", "_keep_alive")

    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self._chunked = False
        self._suppress_body = False
        self._started = False
        self._keep_alive = True

    # ---- head ----------------------------------------------------------
    def encode_response(
        self,
        status: int,
        headers: HeaderList,
        *,
        keep_alive: bool,
        head_request: bool,
        http_version: str,
    ) -> bytes:
        if self._started:
            raise FramingError("response already started")
        if not 200 <= status <= 599:
            raise FramingError(f"invalid response status: {status}")

        self._started = True
        self._keep_alive = keep_alive
        self._suppress_body = head_request or status in _NO_BODY_STATUS or status < 200

        names = [name.lower() for name, _ in headers]
        has_length = b"content-length" in names
        te_value = b""
        for name, value in headers:
            if name.lower() == b"transfer-encoding":
                te_value = value.strip().lower()
                break

        out: list[bytes] = []
        if te_value:
            # The application chose the framing. Only "chunked" is supported: a
            # 1.1 server cannot produce any other transfer coding, and keeping
            # the header while framing differently is how servers get caught in
            # request smuggling.
            if te_value != b"chunked" and not te_value.endswith(b", chunked"):
                raise FramingError(f"unsupported transfer-encoding: {te_value!r}")
            self._chunked = True
        elif status < 200 or status in _NO_BODY_STATUS:
            self._chunked = False
        elif has_length:
            self._chunked = False
        elif http_version == "1.0":
            # No length and no chunking: the only delimiter left is the close.
            self._chunked = False
        else:
            self._chunked = True

        out.append(b"HTTP/1.1 %d %s\r\n" % (status, reason_phrase(status)))
        for name, value in headers:
            lowered = name.lower()
            if self._chunked and lowered == b"content-length":
                # Same choice h11 makes: Transfer-Encoding wins, and leaving a
                # Content-Length next to it invites smuggling.
                continue
            out.append(name + b": " + value + b"\r\n")
        if self._chunked and b"transfer-encoding" not in names:
            out.append(b"Transfer-Encoding: chunked\r\n")
        if not keep_alive and b"connection" not in names:
            out.append(b"Connection: close\r\n")
        out.append(b"\r\n")
        return b"".join(out)

    def encode_informational(self, status: int, headers: HeaderList) -> bytes:
        out = [b"HTTP/1.1 %d %s\r\n" % (status, reason_phrase(status))]
        for name, value in headers:
            out.append(name + b": " + value + b"\r\n")
        out.append(b"\r\n")
        return b"".join(out)

    # ---- body ----------------------------------------------------------
    def encode_body(self, data: bytes) -> bytes:
        if not data or self._suppress_body:
            return b""
        if self._chunked:
            return b"%x\r\n" % len(data) + data + b"\r\n"
        return data

    def encode_end(self) -> bytes:
        if not self._started:
            raise FramingError("response never started")
        if self._chunked and not self._suppress_body:
            return b"0\r\n\r\n"
        return b""
