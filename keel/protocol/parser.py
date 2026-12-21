"""HTTP parser abstraction (sans-IO).

The interface covers *both* directions because frame encoding is inseparable
from framing state: whoever decides "this body is chunked" must also emit the
terminating chunk.

Implementations

* :mod:`keel.protocol.h11_impl` - the reference. h11 owns both the parse and the
  response state machine, and always available.
* :mod:`keel.protocol.httptools_impl` - the fast path. llhttp parses, and
  :mod:`keel.protocol.framer` reproduces h11's framing decisions byte for byte
  (there is a differential test that keeps them honest).
* :mod:`keel.protocol.cpp_impl` - the optional C++ HTTP/1.1 parser, selected
  explicitly because it rejects HTTP/1.0.

``auto`` prefers httptools when it is installed; the difference is isolated to
this factory, so nothing else in the server knows which one is running.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from keel._typing import HeaderList
from keel.errors import ConfigError, ConfigValidationError
from keel.protocol.framer import ResponseFramer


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


class FramedParser(HTTPParser):
    """Response encoding shared by request-only backends."""

    def __init__(self) -> None:
        self._framer = ResponseFramer()
        self._context = (True, False, "1.1")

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


def cpp_available() -> bool:
    """Can this interpreter load the optional C++ extension?"""
    try:
        from keel.protocol.cpp import Parser  # noqa: F401
    except ImportError:
        return False
    return True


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
    if choice == "cpp":
        try:
            from keel.protocol.cpp_impl import CppParser
        except ImportError as exc:
            raise ConfigValidationError(
                "parser='cpp' requires the native extension. Reinstall keel-server "
                "with a C++20 compiler and CPython headers or use --parser auto"
            ) from exc
        try:
            return CppParser(
                max_request_line=config.max_request_line,
                max_header_count=config.max_header_count,
                max_header_size=config.max_header_size,
                max_body_size=config.max_body_size,
            )
        except OverflowError as exc:
            raise ConfigValidationError(f"invalid C++ parser limits: {exc}") from exc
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
