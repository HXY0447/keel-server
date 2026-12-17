"""Protocol-level error helpers shared by the parser and the connection."""

from __future__ import annotations

import http


def reason_phrase(status: int) -> bytes:
    try:
        return http.HTTPStatus(status).phrase.encode("ascii")
    except ValueError:
        return b""
