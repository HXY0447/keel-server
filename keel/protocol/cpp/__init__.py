"""Incremental HTTP/1.1 parsing with the optional C++ extension.

Pass the unconsumed suffix back to Parser.feed(), even when empty, until
State.NEED_MORE, State.COMPLETE or State.ERROR. Call finish() on transport
EOF and reset() before parsing another message. Parser.body borrows the
input buffer, so copy the view before reusing mutable input.
"""

from ._types import Error, Field, Framing, Head, Limits, Mode, Result, State
from ._native import Parser, error_message

__all__ = [
    "Error", "Field", "Framing", "Head", "Limits", "Mode", "Parser", "Result",
    "State", "error_message",
]
