"""Which entry point the caller gets: supervised or in-process.

This is the decision that used to make `--workers 1` a server without a master -
no SIGHUP handling, no config watcher - so it is worth pinning down explicitly.
"""

from __future__ import annotations

import argparse
import unittest

from keel.api import use_supervisor
from keel.cli import build_parser
from keel.config.snapshot import Config


class DispatchTests(unittest.TestCase):
    def test_library_default_keeps_the_old_behaviour(self):
        # keel.run("app:app") stays inside the calling process: forking a
        # notebook's threaded host is a bad trade for a library call.
        self.assertFalse(use_supervisor(Config(), None))
        self.assertFalse(use_supervisor(Config(workers=1), None))

    def test_more_than_one_worker_always_supervises(self):
        self.assertTrue(use_supervisor(Config(workers=2), None))
        self.assertTrue(use_supervisor(Config(workers=8), None))

    def test_explicit_flag_wins(self):
        self.assertTrue(use_supervisor(Config(workers=1), True))
        self.assertFalse(use_supervisor(Config(workers=4), False))


class CliTests(unittest.TestCase):
    def parse(self, *argv) -> argparse.Namespace:
        return build_parser().parse_args(["run", *argv])

    def test_the_cli_supervises_by_default(self):
        for argv in (["app:app"], ["app:app", "--workers", "1"], ["app:app", "--workers", "4"]):
            with self.subTest(argv=argv):
                args = self.parse(*argv)
                self.assertIs(args.supervise, True)

    def test_single_process_opts_out(self):
        args = self.parse("app:app", "--single-process")
        self.assertIs(args.supervise, False)
        self.assertIsNone(args.workers)

    def test_no_access_log_thread_keeps_logging_enabled(self):
        self.assertIsNone(self.parse("app:app").access_log_thread)
        args = self.parse("app:app", "--no-access-log-thread")
        self.assertIs(args.access_log_thread, False)
        self.assertIsNone(args.access_log)

    def test_workers_default_is_unset_so_the_config_decides(self):
        self.assertIsNone(self.parse("app:app").workers)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
