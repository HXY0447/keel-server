"""HTTP parser abstraction (sans-IO).

The interface covers *both* directions because frame encoding is inseparable
from framing state: whoever decides "this body is chunked" must also emit the
terminating chunk.

Two implementations:

* :mod:`keel.protocol.h11_impl` - the reference. h11 owns both the parse and the
  response state machine, and always available.
* :mod:`keel.protocol.httptools_impl` - the fast path. llhttp parses, and
  :mod:`keel.protocol.framer` reproduces h11's framing decisions byte for byte
  (there is a differential test that keeps them honest).

``auto`` prefers httptools when it is installed; the difference is isolated to
this factory, so nothing else in the server knows which one is running.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from keel._typing import HeaderList
from keel.errors import ConfigError


class HTTPParser(ABC):
    @abstractmethod
    def feed_data(self, data: bytes) -> None:
        """Append bytes. Must not raise on malformed input; report via events."""

    @abstractmethod
    def next_event(self) -> Any:
        """Return a ParseEvent, ``NEED_DATA`` or ``PAUSED``."""

    @abstractmethod
    def can_recycle(self) -> bool:
        """True when a new request/response cycle may start on this connection."""

    @abstractmethod
    def start_next_cycle(self) -> None: ...

    @abstractmethod
    def encode_response(self, status: int, headers: HeaderList) -> bytes: ...

    @abstractmethod
    def encode_body(self, data: bytes) -> bytes: ...

    @abstractmethod
    def encode_end(self) -> bytes: ...

    @abstractmethod
    def encode_informational(self, status: int, headers: HeaderList) -> bytes: ...

    def set_response_context(
        self, *, keep_alive: bool, head_request: bool, http_version: str
    ) -> None:
        """Optional hint before ``encode_response``.

        h11 keeps its own connection state and ignores this. A callback parser
        has no such state, so it needs to be told what the request was - the
        parser's "current message" may already be the next one on a pipelined
        connection.
        """
        return None

    # ---- protocol switch (RFC 6455 upgrades) ---------------------------
    def switch_protocol(self) -> None:
        """Abandon HTTP framing: this connection now carries something else.

        Called *after* the 101 has been encoded. Whatever the parser still holds
        must stop being interpreted as HTTP; a backend that cannot do that
        should keep its buffer to itself (see ``take_trailing``).
        """
        return None

    def take_trailing(self) -> bytes:
        """Bytes that arrived after the request, handed to the new protocol.

        Only meaningful right after :meth:`switch_protocol`. A backend that
        cannot report its consumed offset returns ``b""``; the caller must treat
        that as "nothing arrived early", not as an error.
        """
        return b""


def httptools_available() -> bool:
    """Is the optional C parser importable?"""
    try:
        import httptools  # noqa: F401
    except Exception:  # pragma: no cover - depends on the install
        return False
    return True


def create_parser(config) -> HTTPParser:
    """Build the parser the configuration asks for.

    ``auto`` prefers httptools when it is installed and falls back to h11. That
    ordering is deliberate: the pure-Python parser is the reference (it is
    always available and its errors are precise), the C one is the fast path.
    """
    choice = config.parser
    if choice == "httptools":
        if not httptools_available():  # pragma: no cover - guarded by validate()
            raise ConfigError(
                "parser='httptools' needs the httptools package; "
                "install it with 'pip install httptools' or use --parser h11"
            )
        return _httptools(config)
    if choice == "h11":
        return _h11(config)
    if choice != "auto":
        raise ConfigError(f"unknown parser: {choice!r}")
    if httptools_available():
        return _httptools(config)
    return _h11(config)


def _h11(config) -> HTTPParser:
    from keel.protocol.h11_impl import H11Parser

    return H11Parser(
        max_incomplete_event_size=config.max_header_size,
        max_request_line=config.max_request_line,
        max_header_count=config.max_header_count,
        max_header_size=config.max_header_size,
        max_body_size=config.max_body_size,
    )


def _httptools(config) -> HTTPParser:
    from keel.protocol.httptools_impl import HttptoolsParser

    return HttptoolsParser(
        max_request_line=config.max_request_line,
        max_header_count=config.max_header_count,
        max_header_size=config.max_header_size,
        max_body_size=config.max_body_size,
    )
