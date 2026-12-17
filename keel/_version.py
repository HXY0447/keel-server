"""The package version, in one place.

``pyproject.toml`` reads it back through ``[tool.setuptools.dynamic]`` so the
packaged metadata cannot drift from what the code reports, and
``Config.server_header`` derives from it so a ``server:`` header never
advertises a version the process is not running.

Kept free of imports on purpose: setuptools parses this module statically when
it resolves the dynamic version, without importing the package (which would
pull in asyncio and the whole server).
"""

from __future__ import annotations

VERSION = "0.1.0"

__all__ = ["VERSION"]
