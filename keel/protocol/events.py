"""Parser events.

A deliberately small vocabulary. Streaming parsers (httptool) and
state-machine parsers (h11) can both be projected onto it, which keeps the
connection layer parser-agnostic.
"""

from __future__ import annotations

from dataclasses import dataclass

NEED_DATA = object()
PAUSED = object()


@dataclass(slots=True, frozen=True)
class RequestStart:
    method: bytes
    target: bytes
    http_version: str


@dataclass(slots=True, frozen=True)
class Header:
    name: bytes
    value: bytes


@dataclass(slots=True, frozen=True)
class HeadersComplete:
    keep_alive: bool = True
    expect_continue: bool = False


@dataclass(slots=True, frozen=True)
class BodyChunk:
    data: bytes


@dataclass(slots=True, frozen=True)
class BodyComplete:
    pass


@dataclass(slots=True, frozen=True)
class ConnectionClosed:
    pass


@dataclass(slots=True, frozen=True)
class ParseError:
    kind: str
    message: str
    status: int = 400
