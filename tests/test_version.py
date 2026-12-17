"""Version reporting: one source of truth.

The package version used to be typed twice - ``keel/__init__.py`` said 0.0.1
while ``pyproject.toml`` said 0.1.0 - and the ``server:`` response header was a
third hardcoded copy. These tests pin the invariant down so it cannot drift
again: the module attribute, the packaged metadata and the header all agree.
"""

from __future__ import annotations

import re
import subprocess
import sys
import unittest
from pathlib import Path

import keel
from keel._version import VERSION
from keel.cli import main
from keel.config.snapshot import Config

ROOT = Path(__file__).resolve().parent.parent
#: PEP 440-ish: what a wheel name and ``pip`` will accept.
_VERSION_RE = re.compile(r"^\d+\.\d+\.\d+((a|b|rc)\d+)?(\.post\d+)?(\.dev\d+)?$")


class VersionSourceTests(unittest.TestCase):
    def test_the_module_attribute_comes_from_the_version_module(self):
        self.assertEqual(keel.__version__, VERSION)

    def test_the_version_looks_like_a_release_version(self):
        self.assertRegex(VERSION, _VERSION_RE)

    def test_pyproject_declares_it_dynamically(self):
        # A static ``version = "..."`` in [project] is the duplication that
        # caused the drift; the wheel must read keel/_version.py instead.
        text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
        self.assertIn('dynamic = ["version"]', text)
        self.assertIn('version = { attr = "keel._version.VERSION" }', text)
        project = text.split("[project]", 1)[1].split("[", 1)[0]
        self.assertNotRegex(project, r"(?m)^version\s*=")

    def test_server_header_follows_the_version(self):
        self.assertEqual(Config().server_header, f"keel/{VERSION}")

    def test_an_explicit_server_header_is_still_honoured(self):
        self.assertEqual(Config(server_header="hidden/1").server_header, "hidden/1")
        self.assertEqual(Config(server_header="").server_header, "")


class VersionOutputTests(unittest.TestCase):
    def test_the_cli_reports_the_same_version(self):
        import contextlib
        import io

        out = io.StringIO()
        with contextlib.redirect_stdout(out), self.assertRaises(SystemExit) as raised:
            main(["--version"])
        self.assertEqual(raised.exception.code, 0)
        self.assertEqual(out.getvalue().strip(), f"keel {VERSION}")

    def test_python_dash_m_reports_it_too(self):
        result = subprocess.run(
            [sys.executable, "-m", "keel", "--version"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), f"keel {VERSION}")


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
