"""Keel test suite (stdlib unittest; pytest also collects it).

The library logs to stderr through the ``keel`` logger. Tests exercise failure
paths on purpose, so without this the run output would be full of resent
SIGKILLs and restart decisions. Tests that care about a record attach their own
handler.

**Parser backend switch.** ``parser="auto"`` prefers httptools when it is
installed, so with the optional dependency present the suite would only ever
exercise the C parser. Setting ``KEEL_TEST_PARSER=h11`` (or ``httptools``) runs
every connection in the suite on the chosen backend, which is how the two
implementations are kept honest beyond the differential tests::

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
if _forced in ("h11", "httptools"):
    import dataclasses

    import keel.protocol.http1 as _http1

    _real_create_parser = _http1.create_parser

    def _forced_create_parser(config):
        return _real_create_parser(dataclasses.replace(config, parser=_forced))

    _http1.create_parser = _forced_create_parser
