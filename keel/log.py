"""Logging setup.
"""

from __future__ import annotations

import logging
import sys

_LEVELS = {
    "critical": logging.CRITICAL,
    "error": logging.ERROR,
    "warning": logging.WARNING,
    "info": logging.INFO,
    "debug": logging.DEBUG,
    "trace": logging.DEBUG,
}

_CONFIGURED = False
_PREFIX = ""


class _PrefixFilter(logging.Filter):
    """Stamp every record with the process prefix (``w2/4711``).

    With several workers writing to the same stderr there is no other way to
    tell which one logged a traceback.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        record.keel_prefix = _PREFIX
        return True


def set_log_prefix(prefix: str | None) -> None:
    global _PREFIX
    _PREFIX = f"[{prefix}] " if prefix else ""


def setup_logging(level: str = "info") -> None:
    global _CONFIGURED
    logger = logging.getLogger("keel")
    logger.setLevel(_LEVELS.get(level.lower(), logging.INFO))
    if _CONFIGURED:
        return
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(
        logging.Formatter(
            fmt="%(asctime)s %(levelname)-7s %(keel_prefix)s%(name)-14s %(message)s",
            datefmt="%H:%M:%S",
        )
    )
    handler.addFilter(_PrefixFilter())
    logger.addHandler(handler)
    logger.propagate = False
    _CONFIGURED = True


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(f"keel.{name}")
