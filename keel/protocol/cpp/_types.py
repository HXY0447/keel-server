"""Python counterparts of http11.hpp. Enum values and tuple order are ABI."""

from enum import IntEnum
from typing import NamedTuple


class Mode(IntEnum):
    REQUEST = 0
    RESPONSE = 1
    RESPONSE_TO_HEAD = 2
    RESPONSE_TO_CONNECT = 3


class State(IntEnum):
    NEED_MORE = 0
    HEAD_COMPLETE = 1
    BODY_CHUNK = 2
    TRAILERS = 3
    COMPLETE = 4
    ERROR = 5


class Framing(IntEnum):
    NONE = 0
    CONTENT_LENGTH = 1
    CHUNKED = 2
    UNTIL_EOF = 3
    TUNNEL = 4


class Error(IntEnum):
    NONE = 0
    STORAGE_EXHAUSTED = 1
    UNEXPECTED_EOF = 2
    INVALID_LINE_ENDING = 3
    INVALID_START_LINE = 4
    INVALID_METHOD = 5
    INVALID_TARGET = 6
    UNSUPPORTED_VERSION = 7
    INVALID_STATUS = 8
    INVALID_FIELD_NAME = 9
    INVALID_FIELD_VALUE = 10
    INVALID_HOST = 11
    MISSING_HOST = 12
    DUPLICATE_HOST = 13
    INVALID_CONTENT_LENGTH = 14
    CONFLICTING_FRAMING = 15
    UNSUPPORTED_TRANSFER_ENCODING = 16
    INVALID_CONNECTION = 17
    INVALID_CHUNK_SIZE = 18
    INVALID_CHUNK_EXTENSION = 19
    INVALID_CHUNK_TERMINATOR = 20
    FORBIDDEN_TRAILER = 21
    HEAD_TOO_LARGE = 22
    URL_TOO_LONG = 23
    FIELD_TOO_LONG = 24
    TOO_MANY_HEADERS = 25
    BODY_TOO_LARGE = 26
    CHUNK_LINE_TOO_LONG = 27
    CHUNK_OVERHEAD_TOO_LARGE = 28
    TRAILERS_TOO_LARGE = 29
    TOO_MANY_TRAILERS = 30


class Result(NamedTuple):
    state: State
    consumed: int


class Field(NamedTuple):
    name: bytes
    value: bytes


class Head(NamedTuple):
    version: bytes
    method: bytes
    url: bytes
    authority: bytes
    status: int
    reason: bytes
    content_length: int | None
    framing: Framing
    keep_alive: bool
    has_body: bool


class Limits(NamedTuple):
    """Line and section limits include the terminating CRLF."""

    max_head_bytes: int = 32 * 1024
    max_url_bytes: int = 8 * 1024
    max_headers: int = 100
    max_field_bytes: int = 8 * 1024
    max_body_bytes: int = 64 * 1024 * 1024
    max_chunk_line_bytes: int = 1024
    max_chunk_overhead_bytes: int = 16 * 1024 * 1024
    max_trailer_bytes: int = 8 * 1024
    max_trailers: int = 32
