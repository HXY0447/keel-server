"""Event loop selection: ``--loop auto | uvloop | asyncio``.

The interesting cases are all about *absence*, so most of these tests run
against a stand-in ``uvloop`` module injected into ``sys.modules``: uvloop
cannot be installed on Windows (where this suite also has to pass), and even on
Linux the suite must not require an optional accelerator to be present.

What is *not* covered here: uvloop's own runtime behaviour (transport write
buffers, ``connect_accepted_socket``, signal handlers). That is uvloop's test
suite, and it cannot run on a machine without the module. ``RealUvloopTests``
runs for real where uvloop is available and skips elsewhere, so a Linux CI with
the ``fast`` extra still checks the loop end to end.
"""

from __future__ import annotations

import asyncio
import contextlib
import io
import sys
import types
import unittest
from contextlib import redirect_stdout
from unittest import mock

from keel.cli import build_parser
from keel.config.classify import ROLL, class_of, diff
from keel.config.snapshot import Config
from keel.errors import ConfigError, ConfigValidationError, ExitCode
from keel.runtime import loop as event_loop

class _StubLoop:
    """A uvloop-shaped loop: enough for ``create``/``loop_name``, nothing more.

    ``__module__`` is what makes ``loop_name`` report "uvloop" - the real loop
    is ``uvloop.Loop``, a name nobody would grep for.
    """

    __module__ = "uvloop"

    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True

    def is_closed(self):
        return self.closed


@contextlib.contextmanager
def fake_uvloop(*, version: str = "0.21.0", platform: str = "linux", broken: bool = False):
    """Pretend uvloop is installed on ``platform``."""
    module = types.ModuleType("uvloop")
    module.__version__ = version
    module.created = []  # type: ignore[attr-defined]

    if broken:

        def new_event_loop():
            raise RuntimeError("libuv shared object is missing")

    else:

        def new_event_loop():
            loop = _StubLoop()
            module.created.append(loop)  # type: ignore[attr-defined]
            return loop

    module.new_event_loop = new_event_loop  # type: ignore[attr-defined]
    with mock.patch.object(sys, "platform", platform), mock.patch.dict(
        sys.modules, {"uvloop": module}
    ):
        yield module


@contextlib.contextmanager
def no_uvloop(*, platform: str = "linux"):
    """A machine that cannot import uvloop."""
    # Removing the cached module would still allow a fresh import from disk.
    with mock.patch.object(sys, "platform", platform), mock.patch.dict(
        sys.modules, {"uvloop": None}
    ):
        yield


class AvailabilityTests(unittest.TestCase):
    def test_availability_reports_the_version_when_present(self):
        with fake_uvloop(version="0.21.0"):
            usable, description = event_loop.availability()
        self.assertTrue(usable)
        self.assertEqual(description, "uvloop 0.21.0")

    def test_availability_explains_absence(self):
        with no_uvloop():
            usable, description = event_loop.availability()
        self.assertFalse(usable)
        self.assertIn("not installed", description)

    def test_windows_is_unsupported_not_missing(self):
        """A Windows operator must not be told to pip install what cannot build."""
        with no_uvloop(platform="win32"):
            usable, description = event_loop.availability()
        self.assertFalse(usable)
        self.assertIn("does not support win32", description)

    def test_this_host_agrees_with_a_real_import(self):
        try:
            import uvloop  # noqa: F401
        except Exception:
            self.assertFalse(event_loop.availability()[0])


class ResolveTests(unittest.TestCase):
    def test_asyncio_is_honoured_without_probing(self):
        with fake_uvloop() as module:
            self.assertEqual(event_loop.resolve("asyncio"), ("asyncio", "requested"))
            self.assertEqual(module.created, [])

    def test_auto_prefers_uvloop_when_it_imports(self):
        with fake_uvloop(version="0.21.0"):
            self.assertEqual(event_loop.resolve("auto"), ("uvloop", "0.21.0"))

    def test_auto_falls_back_quietly(self):
        with no_uvloop():
            backend, why = event_loop.resolve("auto")
        self.assertEqual(backend, "asyncio")
        self.assertIn("not installed", why)

    def test_explicit_uvloop_refuses_to_fall_back(self):
        """``loop = uvloop`` that silently runs asyncio is a perf mystery."""
        with no_uvloop():
            with self.assertRaises(ConfigError) as caught:
                event_loop.resolve("uvloop")
        message = str(caught.exception)
        self.assertIn("uvloop is not installed", message)
        self.assertIn("keel-server[fast]", message)

    def test_explicit_uvloop_on_windows_says_it_cannot_be_built(self):
        with no_uvloop(platform="win32"):
            with self.assertRaises(ConfigError) as caught:
                event_loop.resolve("uvloop")
        message = str(caught.exception)
        self.assertIn("cannot be built on this platform", message)
        self.assertNotIn("pip install", message)

    def test_unknown_choice_lists_the_valid_ones(self):
        with self.assertRaises(ConfigError) as caught:
            event_loop.resolve("trio")
        self.assertIn("auto, uvloop, asyncio", str(caught.exception))


class CreateTests(unittest.TestCase):
    def setUp(self):
        self._loops = []

    def tearDown(self):
        for loop in self._loops:
            if not loop.is_closed() and hasattr(loop, "close"):
                loop.close()

    def _track(self, loop):
        self._loops.append(loop)
        return loop

    def test_auto_builds_the_uvloop_loop(self):
        with fake_uvloop() as module:
            loop = self._track(event_loop.create("auto"))
            self.assertIs(loop, module.created[0])
        self.assertEqual(event_loop.loop_name(loop), "uvloop")

    def test_asyncio_never_touches_uvloop(self):
        """``--loop asyncio`` must not import the accelerator, not even lazily."""
        with fake_uvloop() as module:
            loop = self._track(event_loop.create("asyncio"))
            self.assertEqual(module.created, [])
        self.assertIsInstance(loop, asyncio.AbstractEventLoop)
        self.assertNotEqual(event_loop.loop_name(loop), "uvloop")

    def test_a_broken_install_degrades_under_auto_but_not_when_forced(self):
        with fake_uvloop(broken=True):
            loop = self._track(event_loop.create("auto"))
            self.assertNotEqual(event_loop.loop_name(loop), "uvloop")
            with self.assertRaises(ConfigError):
                event_loop.create("uvloop")

    def test_loop_name_speaks_the_flag_vocabulary(self):
        """``--loop asyncio`` and the log line must use the same word."""
        loop = self._track(asyncio.new_event_loop())
        self.assertEqual(event_loop.loop_name(loop), "asyncio")

    @unittest.skipUnless(sys.platform == "win32", "Windows-only rule")
    def test_windows_connections_use_iocp_even_with_a_shared_listener(self):
        for shared in (False, True):
            for choice in ("auto", "asyncio"):
                loop = self._track(event_loop.create(choice, shared_listener=shared))
                self.assertIsInstance(loop, asyncio.ProactorEventLoop)

    @unittest.skipIf(sys.platform == "win32", "uvloop does not build on Windows")
    def test_shared_listener_does_not_override_the_choice_elsewhere(self):
        with fake_uvloop() as module:
            loop = self._track(event_loop.create("auto", shared_listener=True))
            self.assertIs(loop, module.created[0])


class RunTests(unittest.TestCase):
    def test_run_drives_and_closes_the_loop(self):
        seen = {}

        async def main():
            seen["loop"] = asyncio.get_running_loop()
            return "done"

        self.assertEqual(event_loop.run(main(), choice="asyncio"), "done")
        self.assertTrue(seen["loop"].is_closed())

    def test_a_refused_choice_does_not_leak_the_coroutine(self):
        """Otherwise the real error arrives as "coroutine was never awaited"."""
        coro = asyncio.sleep(0)
        with no_uvloop():
            with self.assertRaises(ConfigError):
                event_loop.run(coro, choice="uvloop")
        self.assertIsNone(coro.cr_frame)

    def test_run_creates_the_loop_from_the_choice(self):
        async def main():
            return "ok"

        with mock.patch.object(
            event_loop, "create", wraps=event_loop.create
        ) as create:
            event_loop.run(main(), choice="asyncio", shared_listener=True)
        create.assert_called_once_with("asyncio", shared_listener=True)


class ConfigTests(unittest.TestCase):
    def test_default_is_auto(self):
        self.assertEqual(Config().loop, "auto")

    def test_validation_rejects_unknown_backends(self):
        with self.assertRaises(ConfigValidationError) as caught:
            Config(loop="trio").validate()
        self.assertIn("unknown loop", str(caught.exception))

    def test_auto_and_asyncio_validate_everywhere(self):
        Config(loop="auto").validate()
        Config(loop="asyncio").validate()

    def test_uvloop_validates_only_where_it_can_run(self):
        with no_uvloop():
            with self.assertRaises(ConfigValidationError) as caught:
                Config(loop="uvloop").validate()
            self.assertIn("not usable here", str(caught.exception))
        with fake_uvloop():
            Config(loop="uvloop").validate()

    def test_a_loop_change_needs_new_workers(self):
        """The loop is created before the server binds: it cannot swap in place."""
        self.assertEqual(class_of("loop"), ROLL)
        changes = diff(Config(), Config(loop="asyncio"))
        self.assertEqual(changes.roll, {"loop": ("auto", "asyncio")})
        self.assertTrue(changes.needs_rollout)

    def test_workers_receive_the_choice_in_their_spec(self):
        self.assertEqual(Config(loop="asyncio").to_dict()["loop"], "asyncio")


class CliTests(unittest.TestCase):
    def setUp(self):
        self.parser = build_parser()

    def test_the_flag_defaults_to_unset(self):
        self.assertIsNone(self.parser.parse_args(["run", "app:app"]).loop)

    def test_every_choice_parses(self):
        for choice in ("auto", "uvloop", "asyncio"):
            args = self.parser.parse_args(["run", "app:app", "--loop", choice])
            self.assertEqual(args.loop, choice)

    def test_an_unknown_backend_is_a_usage_error(self):
        with self.assertRaises(SystemExit) as caught:
            self.parser.parse_args(["run", "app:app", "--loop", "trio"])
        self.assertEqual(caught.exception.code, ExitCode.CONFIG)

    def test_the_help_mentions_all_three_choices(self):
        buffer = io.StringIO()
        with redirect_stdout(buffer), self.assertRaises(SystemExit):
            self.parser.parse_args(["run", "--help"])
        help_text = buffer.getvalue()
        self.assertIn("--loop", help_text)
        for choice in ("auto", "uvloop", "asyncio"):
            self.assertIn(choice, help_text)


class WiringTests(unittest.TestCase):
    """The choice has to survive the trip from config to the loop."""

    def test_in_process_mode_passes_the_configured_choice(self):
        from keel import api

        seen = {}

        def fake_run(coro, *, choice, shared_listener=False):
            seen["choice"] = choice
            coro.close()
            return 0

        with mock.patch.object(api.event_loop, "run", fake_run), mock.patch.object(
            api, "setup_logging"
        ), mock.patch.object(api.event_loop, "announce"):
            code = api.run(
                "tests.fake_apps:asgi_app",
                loop="asyncio",
                supervise=False,
                access_log=False,
                metrics_bind="",
            )
        self.assertEqual(code, 0)
        self.assertEqual(seen["choice"], "asyncio")

    def test_announce_reports_the_backend_once(self):
        with fake_uvloop(version="0.21.0"), self.assertLogs(
            "keel.runtime.loop", level="INFO"
        ) as captured:
            event_loop.announce("auto")
        self.assertIn("event loop: uvloop (0.21.0)", captured.output[0])


@unittest.skipUnless(
    event_loop.availability()[0], "uvloop is not usable on this platform"
)
class RealUvloopTests(unittest.TestCase):
    """Runs where uvloop is installed; skipped on Windows and plain Linux CI."""

    def test_a_real_uvloop_loop_is_selected_and_drives_the_coroutine(self):
        async def main():
            return event_loop.loop_name(asyncio.get_running_loop())

        self.assertEqual(event_loop.run(main(), choice="uvloop"), "uvloop")

    def test_this_host_reports_uvloop_accurately(self):
        usable, description = event_loop.availability()
        self.assertTrue(usable, description)
