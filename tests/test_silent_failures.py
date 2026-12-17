"""A capability that could not be installed must be reported, not swallowed.

Every case here is "the code took a fallback and said nothing": a signal handler
that could not be installed, an access log that cannot be written or rotated, an
operator wondering why SIGHUP does nothing or why the file stays empty.
"""

from __future__ import annotations

import os
import signal
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from keel import api
from keel.obs.access import AccessLogger


class SignalInstallTests(unittest.TestCase):
    class FakeLoop:
        """Records what it was asked to do; can refuse either mechanism."""

        def __init__(self, *, loop_raises: bool = False) -> None:
            self.handlers: dict[int, object] = {}
            self.threadsafe: list[object] = []
            self.loop_raises = loop_raises

        def add_signal_handler(self, sig, callback):
            if self.loop_raises:
                raise NotImplementedError("this loop cannot handle signals")
            self.handlers[sig] = callback

        def call_soon_threadsafe(self, callback, *args):
            self.threadsafe.append(callback)

        def remove_signal_handler(self, sig):  # pragma: no cover - cleanup only
            return self.handlers.pop(sig, None)

    def test_the_loop_path_is_preferred(self):
        loop = self.FakeLoop()
        installed = api._install_stop_signals(loop, "stop")
        self.assertEqual(sorted(installed), sorted(api._stop_signals()))
        self.assertEqual(len(loop.handlers), len(installed))
        self.assertEqual(loop.threadsafe, [])

    def test_a_failing_loop_falls_back_to_signal_signal(self):
        loop = self.FakeLoop(loop_raises=True)
        with mock.patch.object(signal, "signal") as install:
            installed = api._install_stop_signals(loop, "stop")
        self.assertEqual(sorted(installed), sorted(api._stop_signals()))
        self.assertEqual(install.call_count, len(installed))

        # The fallback must hop back onto the loop: a raw handler runs in the
        # signal context, where touching the server is not safe.
        for args, _kwargs in install.call_args_list:
            args[1](0, None)  # the handler signal.signal() was given
        self.assertEqual(len(loop.threadsafe), len(installed))

    def test_when_both_fail_the_warning_names_the_signal(self):
        loop = self.FakeLoop(loop_raises=True)
        with mock.patch.object(signal, "signal", side_effect=ValueError("not the main thread")):
            with self.assertLogs("keel.api", level="WARNING") as captured:
                installed = api._install_stop_signals(loop, "stop")

        self.assertEqual(installed, [], "nothing was installed, and that is the point")
        messages = "\n".join(captured.output)
        self.assertIn("cannot install a handler for", messages)
        self.assertIn("SIGINT", messages)
        self.assertIn("will not drain", messages)

    def test_a_partially_installed_set_reports_only_the_failure(self):
        """One signal failing must not hide the ones that worked."""

        def flaky(signum, handler):
            if signum == signal.SIGTERM:
                raise OSError("no")
            return None

        loop = self.FakeLoop(loop_raises=True)
        with mock.patch.object(signal, "signal", side_effect=flaky):
            with self.assertLogs("keel.api", level="WARNING") as captured:
                installed = api._install_stop_signals(loop, "stop")

        self.assertNotIn(signal.SIGTERM, installed)
        self.assertIn(signal.SIGINT, installed)
        self.assertEqual(len(captured.output), 1)
        self.assertIn("SIGTERM", captured.output[0])


class SignalHubTests(unittest.TestCase):
    def test_a_signal_that_cannot_be_handled_is_reported(self):
        from keel.supervisor.signals import SignalHub

        hub = SignalHub()
        real = signal.signal

        def flaky(signum, handler):
            if signum == signal.SIGTERM:
                raise ValueError("not the main thread")
            return real(signum, handler)

        try:
            with mock.patch.object(signal, "signal", side_effect=flaky):
                with self.assertLogs("keel.supervisor.signals", level="WARNING") as captured:
                    hub.install()
            self.assertIn("SIGTERM", "\n".join(captured.output))
            self.assertIn("default action", "\n".join(captured.output))
        finally:
            hub.close()


class AccessLogFailureTests(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = Path(tempfile.mkdtemp(prefix="keel-warn-"))
        self.addCleanup(self._cleanup)

    def _cleanup(self) -> None:
        for path in sorted(self.dir.rglob("*"), reverse=True):
            try:
                path.unlink()
            except OSError:
                pass
        try:
            self.dir.rmdir()
        except OSError:
            pass

    def test_a_write_failure_is_reported_once_per_streak(self):
        logger = AccessLogger(path=str(self.dir / "a.log"), start=False)
        self.addCleanup(logger.close)
        with mock.patch.object(logger._sink, "write", side_effect=OSError("disk full")):
            with self.assertLogs("keel.obs.access", level="WARNING") as captured:
                for index in range(5):
                    logger.record(
                        method="GET", path=f"/{index}", status=200, duration=0.001
                    )
                    logger.flush()
        self.assertEqual(logger.write_errors, 5, "every failure is still counted")
        self.assertEqual(len(captured.output), 1, "one warning per outage, not per record")
        self.assertIn("disk full", captured.output[0])
        self.assertIn("records are dropped", captured.output[0])

    def test_the_warning_reappears_after_the_sink_recovers(self):
        logger = AccessLogger(path=str(self.dir / "b.log"), start=False)
        self.addCleanup(logger.close)
        broken = mock.patch.object(logger._sink, "write", side_effect=OSError("first"))
        with broken:
            with self.assertLogs("keel.obs.access", level="WARNING"):
                logger.record(method="GET", path="/1", status=200, duration=0.001)
                logger.flush()
        # Healthy write resets the streak...
        logger.record(method="GET", path="/2", status=200, duration=0.001)
        logger.flush()
        with mock.patch.object(logger._sink, "write", side_effect=OSError("second")):
            with self.assertLogs("keel.obs.access", level="WARNING") as captured:
                logger.record(method="GET", path="/3", status=200, duration=0.001)
                logger.flush()
        self.assertIn("second", captured.output[0])

    def test_a_rotation_failure_is_reported_once(self):
        logger = AccessLogger(
            path=str(self.dir / "c.log"), max_bytes=1, start=False
        )
        self.addCleanup(logger.close)
        logger.record(method="GET", path="/x", status=200, duration=0.001)
        logger.flush()
        with mock.patch("keel.obs.access.os.replace", side_effect=OSError("in use")):
            with self.assertLogs("keel.obs.access", level="WARNING") as captured:
                for index in range(3):
                    logger.record(
                        method="GET", path=f"/{index}", status=200, duration=0.001
                    )
                    logger.flush()
        self.assertEqual(len(captured.output), 1)
        self.assertIn("cannot rotate", captured.output[0])
        self.assertIn("keeps growing", captured.output[0])


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
