"""Keel test suite (stdlib unittest; pytest also collects it).

The library logs to stderr through the ``keel`` logger. Tests exercise failure
paths on purpose, so without this the run output would be full of resent
SIGKILLs and restart decisions. Tests that care about a record attach their own
handler.

**Parser backend switch.** Set ``KEEL_TEST_PARSER`` to ``h11``, ``httptools`` or
``cpp`` to run connections configured with ``auto`` on a specific backend.
Explicit selections still exercise backend-specific behavior such as
httptools support for HTTP/1.0.

    python -m unittest discover -s tests -t .
    KEEL_TEST_PARSER=h11 python -m unittest discover -s tests -t .

Only the server's lookup is patched (``keel.protocol.http1``), so tests that call
``create_parser`` directly still see the real policy.
"""

import logging
import os

_logger = logging.getLogger("keel")
_logger.addHandler(logging.NullHandler())
_logger.propagate = False

_forced = os.environ.get("KEEL_TEST_PARSER", "").strip().lower()
if _forced in ("h11", "httptools", "cpp"):
    import dataclasses

    import keel.protocol.http1 as _http1

    _real_create_parser = _http1.create_parser

    def _forced_create_parser(config):
        if config.parser == "auto":
            config = dataclasses.replace(config, parser=_forced)
        return _real_create_parser(config)

    _http1.create_parser = _forced_create_parser
