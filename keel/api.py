"""Public entry point.

Two ways to run the same server:

* **supervised** - a master process owns signals, the config watcher and the
  worker table, and one or more workers serve traffic. This is what ``keel run``
  always does, including ``--workers 1``: a lone worker still benefits from
  crash replacement, ``SIGHUP`` reload and file watching.
* **in-process** - the calling process *is* the server
  (``runtime.loop.run(_serve, ...)``, an ``asyncio.run`` that honours the
  ``loop`` setting).
  Used by the library default (``workers > 1`` is the only thing that forces
  supervision) and by ``--single-process``, which is what you want under a
  debugger or in a notebook where forking a threaded host is a bad idea.

``run()`` owns the event loop and the signal handlers in the in-process mode;
everything below it is loop-agnostic so tests and workers can drive the server
directly with ``Server.start()``.
"""

from __future__ import annotations

import asyncio
import signal
from typing import Any

from keel.config.loader import build
from keel.config.snapshot import Config
from keel.errors import AppStartupError, BindError, ConfigError, ExitCode, KeelError
from keel.importer import import_app
from keel.log import get_logger, setup_logging
from keel.runtime import loop as event_loop
from keel.runtime.server import Server

log = get_logger("api")


def run(
    app: Any = None,
    *,
    interface: str | None = None,
    host: str | None = None,
    port: int | None = None,
    uds: str | None = None,
    fd: int | None = None,
    workers: int | None = None,
    threads: int | None = None,
    config: str | None = None,
    supervise: bool | None = None,
    **overrides: Any,
) -> int:
    """Start the server and block until shutdown.

    ``supervise=None`` (the default) keeps the library behaviour: supervision is
    used only when more than one worker is requested, so ``keel.run("app:app")``
    stays inside the calling process. The CLI passes ``supervise=True``
    explicitly, which is why it is supervised even for a single worker.
    """
    cfg = build(
        config,
        interface=interface,
        host=host,
        port=port,
        uds=uds,
        fd=fd,
        workers=workers,
        threads=threads,
        **overrides,
    )
    if app is not None and cfg.apps:
        raise ConfigError("pass either an application reference or [[apps]], not both")
    if app is None and not cfg.apps:
        raise ConfigError(
            "an application reference is required "
            "(or [[apps]] entries in the config file)"
        )
    supervise = use_supervisor(cfg, supervise)
    if supervise:
        return _run_supervised(cfg, app)
    if cfg.workers > 1:
        # Without a master there is nobody to spawn or supervise the extras.
        raise ConfigError(
            "more than one worker requires the supervisor; "
            "drop --single-process or use --workers 1"
        )
    # Configure logging before the line below: _serve would do it, but then the
    # one message that explains what this mode gives up would be swallowed.
    setup_logging(cfg.log_level)
    log.info(
        "running in-process (no supervisor: no SIGHUP reload, no file watching)"
    )
    if cfg.access_log:
        log.info("access log -> %s", cfg.access_log_file or "stderr")
    event_loop.announce(cfg.loop)
    return event_loop.run(_serve(cfg, app), choice=cfg.loop)


def use_supervisor(cfg: Config, supervise: bool | None) -> bool:
    """Decide between the master/worker model and running in this process.

    ``None`` means "the library default": only a worker count above one forces
    supervision, so ``keel.run("app:app")`` behaves exactly as it always has.
    The CLI passes ``True`` outright - a lone worker still wants SIGHUP reload,
    file watching and crash replacement, and those live in the master.
    """
    if supervise is None:
        return cfg.workers > 1
    return supervise


def _run_supervised(cfg: Config, app: Any) -> int:
    """Run under the master/worker supervision model.

    Deliberately outside asyncio: the master must not own an event loop when it
    forks (see ``supervisor.arbiter``).
    """
    from keel.supervisor.arbiter import Arbiter

    try:
        return Arbiter(cfg, app).run()
    except KeelError as exc:
        log.error("%s", exc)
        return int(exc.exit_code)


def _signal_name(signum: int) -> str:
    try:
        return signal.Signals(signum).name
    except ValueError:  # pragma: no cover - platform specific number
        return f"signal {signum}"


def _stop_signals() -> list[int]:
    """Signals that must drain the server before the process exits.

    Windows has no SIGTERM on the console: Ctrl-C arrives as SIGINT and
    Ctrl-Break as SIGBREAK, and without a handler for the latter the default CRT
    action terminates the process without draining anything.
    """
    signals = [signal.SIGINT, signal.SIGTERM]
    sigbreak = getattr(signal, "SIGBREAK", None)
    if sigbreak is not None:
        signals.append(sigbreak)
    return signals


def _install_stop_signals(loop, stop) -> list[int]:
    """Install stop handlers, preferring the loop's own mechanism.

    Returns the signals that are actually handled. A signal that could not be
    installed is *reported* rather than ignored: the process then dies on the
    default action, without draining - which looks like "the server ignores
    Ctrl-C and then vanishes", the least diagnosable failure there is.
    """
    installed: list[int] = []
    for sig in _stop_signals():
        loop_error: BaseException | None = None
        try:
            loop.add_signal_handler(sig, stop)
            installed.append(sig)
            continue
        except (NotImplementedError, RuntimeError, AttributeError) as exc:
            # Windows, or not the main thread: fall back to a plain handler.
            loop_error = exc
        try:
            signal.signal(sig, lambda *_: loop.call_soon_threadsafe(stop))
            installed.append(sig)
        except (ValueError, OSError) as exc:
            loop_reason = type(loop_error).__name__
            if str(loop_error):
                loop_reason = f"{loop_reason}: {loop_error}"
            log.warning(
                "cannot install a handler for %s: %s (the loop's own mechanism "
                "also failed - %s). This process will not drain on that signal; "
                "the default action applies.",
                _signal_name(sig),
                exc,
                loop_reason,
            )
    return installed


async def _serve(cfg: Config, app: Any) -> int:
    setup_logging(cfg.log_level)
    app_obj = None
    if not cfg.apps:
        try:
            app_obj = import_app(app, interface=cfg.interface)
        except KeelError as exc:
            log.error("%s", exc)
            return int(exc.exit_code)

    server = Server(cfg, app_obj)
    loop = asyncio.get_running_loop()

    def _stop() -> None:
        server.request_stop()

    # logrotate's postrotate hook, when this process owns the access log.
    usr1 = getattr(signal, "SIGUSR1", None)
    if usr1 is not None:
        try:
            loop.add_signal_handler(usr1, server.reopen_logs)
        except (NotImplementedError, RuntimeError, AttributeError) as exc:
            # Not fatal: the sink also reopens by itself when it notices the
            # file was rotated, so this only loses the explicit trigger.
            log.debug("SIGUSR1 reopen is unavailable here (%s)", exc)

    installed = _install_stop_signals(loop, _stop)

    try:
        await server.serve()
    except AppStartupError as exc:
        log.error("application startup failed: %s", exc)
        return int(ExitCode.WORKER_BOOT)
    except BindError as exc:
        log.error("%s", exc)
        return int(ExitCode.BIND)
    except KeelError as exc:
        log.error("%s", exc)
        return int(exc.exit_code)
    except asyncio.CancelledError:  # pragma: no cover - external cancel
        return int(ExitCode.FATAL)
    finally:
        for sig in installed:
            try:
                loop.remove_signal_handler(sig)
            except (NotImplementedError, RuntimeError) as exc:  # pragma: no cover
                log.debug("cannot remove the handler for %s: %s", _signal_name(sig), exc)
    return int(ExitCode.OK)
