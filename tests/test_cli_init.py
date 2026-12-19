from __future__ import annotations

import io
import os
import re
import tempfile
import tomllib
import unittest
from contextlib import chdir, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from keel.cli import main
from keel.config.loader import build
from keel.config.snapshot import Config
from keel.errors import ExitCode

EXAMPLE = Path(__file__).resolve().parents[1] / "keel.toml"


class InitTests(unittest.TestCase):
    def setUp(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(chdir(tmp))
        self.enterContext(redirect_stdout(io.StringIO()))
        self.stderr = self.enterContext(redirect_stderr(io.StringIO()))

    def test_init_recreates_the_complete_example(self):
        self.assertEqual(main(["init"]), ExitCode.OK)
        path = Path("keel.toml")
        text = path.read_text(encoding="utf-8")
        # Source distributions only include the packaged template.
        if EXAMPLE.is_file():
            self.assertEqual(text, EXAMPLE.read_text(encoding="utf-8"))
        with mock.patch.dict(os.environ, clear=True):
            cfg = build(path)
        self.assertEqual(cfg.address, "localhost:8763")

        # Include commented examples for optional keys and arrays of tables.
        expanded = re.sub(r"^# (?=\w+\s*=|\[\[)", "", text, flags=re.MULTILINE)
        options = tomllib.loads(expanded)
        self.assertEqual(set(options), set(Config().to_dict()))
        self.assertEqual(len(options["apps"]), 2)
        self.assertEqual(set(options["tls_sni"][0]), {"host", "certfile", "keyfile"})

    def test_existing_file_requires_explicit_force(self):
        path = Path("local.toml")
        self.assertEqual(main(["init", str(path)]), ExitCode.OK)
        original = path.read_bytes()
        path.write_bytes(b"port = 8001\n")
        self.assertEqual(main(["init", str(path)]), ExitCode.CONFIG)
        self.assertIn("--force", self.stderr.getvalue())
        self.assertEqual(path.read_bytes(), b"port = 8001\n")
        self.assertEqual(main(["init", str(path), "--force"]), ExitCode.OK)
        self.assertEqual(path.read_bytes(), original)
        self.assertFalse(Path("keel.toml").exists())

    def test_missing_template_identifies_package_error(self):
        with mock.patch("keel.cli.files", side_effect=FileNotFoundError("missing")):
            self.assertEqual(main(["init"]), ExitCode.CONFIG)
        self.assertIn("packaged example.toml", self.stderr.getvalue())
        self.assertFalse(Path("keel.toml").exists())

    def test_missing_parent_reports_a_config_error(self):
        self.assertEqual(main(["init", "missing/local.toml"]), ExitCode.CONFIG)
        self.assertIn("local.toml", self.stderr.getvalue())
