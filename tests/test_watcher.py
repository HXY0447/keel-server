"""The watcher: debounce, filters, and not firing on the first scan.

The watcher is the trigger for a reload, so a false positive here costs a real
worker replacement. These tests use a real temporary directory and a fake clock,
so they are fast and do not depend on filesystem timestamp resolution.
"""

from __future__ import annotations

import os
import tempfile
import time
import unittest
from pathlib import Path

from keel.watch.watcher import ConfigWatcher


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class WatcherTests(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = Path(tempfile.mkdtemp(prefix="keel-watch-"))
        self.config = self.dir / "keel.toml"
        self.config.write_text("workers = 2\n", encoding="utf-8")
        self.clock = FakeClock()

    def tearDown(self) -> None:
        for path in sorted(self.dir.rglob("*"), reverse=True):
            try:
                path.unlink()
            except (OSError, IsADirectoryError):
                pass
        try:
            self.dir.rmdir()
        except OSError:
            pass

    def make(self, **kwargs) -> ConfigWatcher:
        kwargs.setdefault("clock", self.clock)
        kwargs.setdefault("interval", 1.0)
        kwargs.setdefault("debounce", 0.3)
        return ConfigWatcher(self.config, **kwargs)

    def touch(self, path: Path, content: str = "workers = 3\n") -> None:
        # Ensure a different mtime even on a coarse filesystem clock.
        path.write_text(content, encoding="utf-8")
        stamp = time.time() + 1
        os.utime(path, (stamp, stamp))

    def test_first_scan_only_establishes_a_baseline(self):
        watcher = self.make()
        self.assertFalse(watcher.poll())
        self.clock.advance(5)
        self.assertFalse(watcher.poll(), "a fresh start must not trigger a reload")

    def test_a_change_fires_after_the_debounce_window(self):
        watcher = self.make()
        watcher.poll()
        self.touch(self.config)
        self.assertFalse(watcher.poll(), "too early: interval not elapsed")
        self.clock.advance(1.0)
        watcher.poll()  # detects the change and starts the debounce
        self.clock.advance(0.1)
        self.assertFalse(watcher.poll(), "fired before the debounce elapsed")
        self.clock.advance(0.3)
        self.assertTrue(watcher.poll())
        # and only once
        self.clock.advance(2.0)
        self.assertFalse(watcher.poll())

    def test_editors_write_then_rename_is_one_event(self):
        """Two changes inside the debounce window collapse into one reload."""
        watcher = self.make()
        watcher.poll()
        self.touch(self.config, "workers = 3\n")
        self.clock.advance(1.0)
        watcher.poll()
        self.touch(self.config, "workers = 4\n")   # the rename half of the save
        self.clock.advance(0.1)
        watcher.poll()
        self.clock.advance(0.4)
        self.assertTrue(watcher.poll())
        self.clock.advance(2.0)
        self.assertFalse(watcher.poll(), "the second half of the save fired again")

    def test_ignored_files_do_not_trigger(self):
        watcher = self.make(dirs=[self.dir])
        watcher.poll()
        (self.dir / "__pycache__").mkdir()
        (self.dir / "__pycache__" / "mod.cpython-313.pyc").write_text("x")
        (self.dir / "notes.swp").write_text("x")
        (self.dir / ".git").mkdir()
        (self.dir / ".git" / "HEAD").write_text("ref")
        self.clock.advance(1.0)
        self.assertFalse(watcher.poll())
        self.clock.advance(1.0)
        self.assertFalse(watcher.poll())

    def test_a_source_file_change_triggers(self):
        watcher = self.make(dirs=[self.dir])
        watcher.poll()
        app = self.dir / "app.py"
        app.write_text("print('v1')\n", encoding="utf-8")
        stamp = time.time() + 1
        os.utime(app, (stamp, stamp))
        self.clock.advance(1.0)
        watcher.poll()
        self.clock.advance(0.4)
        self.assertTrue(watcher.poll())

    def test_a_code_change_is_reported_as_code(self):
        """The arbiter has to know *what* changed to do the right thing.

        A config edit is settled by diffing snapshots; a .py edit is invisible to
        that diff and needs new processes. Reporting only "something changed"
        makes one of the two silently do nothing.
        """
        code = self.dir / "src"
        code.mkdir()
        app = code / "app.py"
        app.write_text("v = 1\n", encoding="utf-8")
        watcher = self.make(dirs=[code])
        watcher.poll()
        self.assertFalse(watcher.code_changed, "priming must not count as a change")

        app.write_text("v = 2\n", encoding="utf-8")
        stamp = time.time() + 1
        os.utime(app, (stamp, stamp))
        self.clock.advance(1.0)
        watcher.poll()
        self.clock.advance(0.4)
        self.assertTrue(watcher.poll())
        self.assertTrue(watcher.code_changed)
        self.assertIn(str(app), watcher.changed)

    def test_a_config_edit_is_not_a_code_change(self):
        watcher = self.make(dirs=[self.dir])
        watcher.poll()
        self.touch(self.config, "workers = 4\n")
        self.clock.advance(1.0)
        watcher.poll()
        self.clock.advance(0.4)
        self.assertTrue(watcher.poll())
        self.assertFalse(watcher.code_changed, "only the config file changed")

    def test_a_deleted_config_is_a_change(self):
        watcher = self.make()
        watcher.poll()
        self.config.unlink()
        self.clock.advance(1.0)
        watcher.poll()
        self.clock.advance(0.4)
        self.assertTrue(watcher.poll(), "a missing config must reach the loader")

    def test_disabled_watcher_never_fires(self):
        watcher = ConfigWatcher(None, clock=self.clock, interval=0)
        self.assertFalse(watcher.enabled)
        self.assertFalse(watcher.poll())
        watcher = ConfigWatcher(None, clock=self.clock, interval=1.0)
        self.assertFalse(watcher.enabled)
        self.assertFalse(watcher.poll())
        self.assertEqual(watcher.scans, 0)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
