"""Event loop selection.

Keel is loop-agnostic on purpose: everything below :class:`keel.runtime.Server`
talks to the loop through ``create_server``, ``create_task`` and
``call_soon_threadsafe`` only, so swapping the implementation is a startup
decision rather than an architectural one. ``uvloop`` is a drop-in replacement
for asyncio's default loop built on libuv; on Linux it removes a large part of
the per-request overhead (epoll in edge-triggered mode, Cython data paths) and
it is what most production ASGI deployments end up running.

Three choices, exposed as ``loop`` in the config file and ``--loop`` on the
command line:

``auto``
    uvloop when it can be imported, asyncio otherwise. This is the default: an
    accelerator that has to be switched on by hand is one that stays off.

``uvloop``
    uvloop or nothing. A missing uvloop is a configuration error, not a silent
    fallback - a deployment that believes it runs uvloop and does not has a
    performance mystery to debug, not a typo to fix.

``asyncio``
    Never uvloop. Needed under a debugger (tracing hooks, ``PYTHONASYNCIODEBUG``
    and asyncio's own debug mode behave predictably on the Python loop), on
    platforms uvloop does not support, and when bisecting a suspected
    loop-specific bug.

On Windows the acceptor thread keeps a shared listener out of IOCP. Each
accepted socket belongs to just one worker and can use its proactor loop,
avoiding the 512-socket limit of select(). No global policy is changed.
"""

from __future__ import annotations

import asyncio
import importlib
import sys
from typing import Any, Coroutine, TypeVar

from keel.errors import ConfigError
from keel.log import get_logger

log = get_logger("runtime.loop")

__all__ = [
    "CHOICES",
    "announce",
    "availability",
    "create",
    "install_hint",
    "loop_name",
    "resolve",
    "run",
]

T = TypeVar("T")

#: Accepted values for ``loop`` / ``--loop``. Kept here so the CLI, the config
#: validator and this module cannot drift apart.
CHOICES = ("auto", "uvloop", "asyncio")

_UVLOOP_MODULE = "uvloop"


def _platform_supported() -> bool:
    """Is uvloop buildable on this platform at all?

    It is a libuv binding: Linux, macOS and the BSDs, never Windows. Asked at
    call time rather than import time so the answer cannot go stale, and so a
    test can exercise the non-Windows path on any machine by patching
    ``sys.platform``.
    """
    return not sys.platform.startswith("win")


def _probe() -> tuple[Any | None, str]:
    """Return ``(uvloop module, reason it is unusable)``.

    Never raises: a half-installed uvloop (a wheel whose shared object fails to
    load) must degrade to asyncio under ``auto`` rather than abort the process.
    Nothing is cached, so a test can inject a stand-in module into
    ``sys.modules`` and get its behaviour immediately.
    """
    if not _platform_supported():
        return None, f"uvloop does not support {sys.platform}"
    try:
        return importlib.import_module(_UVLOOP_MODULE), ""
    except ImportError:
        return None, "uvloop is not installed"
    except Exception as exc:  # pragma: no cover - broken install
        return None, f"uvloop cannot be imported ({exc})"


def _version(module: Any) -> str:
    version = getattr(module, "__version__", None)
    return str(version) if version else "unknown version"


def install_hint() -> str:
    """What the operator can do about a missing uvloop.

    "pip install uvloop" is useless advice on a platform where it cannot be
    built, and following it produces a compiler error rather than a server.
    """
    if not _platform_supported():
        return "uvloop cannot be built on this platform - use loop = auto"
    return "install it with: pip install 'keel-server[fast]', or use loop = auto"


def availability() -> tuple[bool, str]:
    """``(usable, description)`` - the description explains either case."""
    module, reason = _probe()
    if module is None:
        return False, reason
    return True, f"uvloop {_version(module)}"


def resolve(choice: str = "auto") -> tuple[str, str]:
    """Decide the backend. Returns ``(backend, why)`` for the log line.

    ``auto`` degrades quietly; an explicit ``uvloop`` does not. The distinction
    matters: with ``auto`` the operator asked for "the best available", and
    asyncio *is* that when uvloop is missing. With ``uvloop`` they asked for a
    specific thing, and pretending otherwise hides a broken image.
    """
    if choice not in CHOICES:
        raise ConfigError(
            f"unknown loop {choice!r}: expected one of {', '.join(CHOICES)}"
        )
    if choice == "asyncio":
        return "asyncio", "requested"
    module, reason = _probe()
    if module is None:
        if choice == "uvloop":
            raise ConfigError(
                f"loop = uvloop was requested but {reason}. {install_hint()}"
            )
        return "asyncio", reason
    return "uvloop", "requested" if choice == "uvloop" else _version(module)


def announce(choice: str = "auto") -> None:
    """Log the effective backend once, at info level.

    Called by whichever process speaks for the deployment (the master, or the
    single process serving in-process). ``auto`` is a policy, not an answer: the
    only other way to learn whether uvloop actually loaded is a worker's debug
    log, and there are N of those.
    """
    backend, why = resolve(choice)
    log.info("event loop: %s (%s)", backend, why)


def loop_name(loop: asyncio.AbstractEventLoop) -> str:
    """The backend name, in the same vocabulary as ``--loop``.

    Deliberately not ``type(loop).__name__``: that is ``Loop`` for uvloop and
    ``_UnixSelectorEventLoop`` for asyncio, neither of which matches the word the
    operator typed. The concrete class is still worth having in a debug log, so
    ``create`` logs it next to this name.
    """
    module = (type(loop).__module__ or "").split(".")[0]
    return "uvloop" if module == "uvloop" else "asyncio"


def create(choice: str = "auto", *, shared_listener: bool = False) -> asyncio.AbstractEventLoop:
    """Build the loop for this process. Does not install it as current.

    The shared listener itself is handled by Server's acceptor on Windows.
    """
    backend, why = resolve(choice)
    if sys.platform == "win32":
        loop = asyncio.ProactorEventLoop()
        reason = "IOCP with threaded accept" if shared_listener else "IOCP"
    elif backend == "uvloop":
        module, _reason = _probe()
        assert module is not None  # resolve() guarantees it
        try:
            loop = module.new_event_loop()
        except Exception as exc:
            # Importable but unusable: a wheel whose libuv is missing imports
            # fine and fails on the first loop. ``auto`` promised "uvloop when
            # it works", so degrade; an explicit request is a configuration
            # error and must say so instead of quietly serving slower.
            if choice == "uvloop":
                raise ConfigError(
                    f"loop = uvloop is not usable here: "
                    f"uvloop cannot create a loop ({exc})"
                ) from exc
            loop = asyncio.new_event_loop()
            reason = f"uvloop cannot create a loop ({exc})"
        else:
            reason = why
    else:
        loop = asyncio.new_event_loop()
        reason = why
    _log_choice(loop, reason)
    return loop


def _log_choice(loop: asyncio.AbstractEventLoop, reason: str) -> None:
    # Debug, not info: every worker logs the same line, and the master already
    # announces the effective backend once (see ``keel.api.run``). The concrete
    # class is included because it is the part that differs per platform
    # (Proactor vs Selector) and per backend.
    log.debug(
        "event loop: %s (%s, %s)", loop_name(loop), type(loop).__name__, reason
    )


def run(
    coro: Coroutine[Any, Any, T],
    *,
    choice: str = "auto",
    shared_listener: bool = False,
) -> T:
    """Run ``coro`` to completion on a freshly created loop, then tear down.

    Replaces ``asyncio.run`` so the loop choice reaches both entry points (the
    in-process mode of :func:`keel.api.run` and every worker). The teardown is
    the same three steps ``asyncio.run`` performs; each is best effort because a
    loop that is already broken must not turn a clean exit into a traceback.
    """
    try:
        loop = create(choice, shared_listener=shared_listener)
    except BaseException:
        # The coroutine was never scheduled; closing it keeps the caller's
        # mistake (a bad --loop) from being reported twice, the second time as
        # "coroutine was never awaited".
        coro.close()
        raise
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(coro)
    finally:
        for shutdown in (loop.shutdown_asyncgens, loop.shutdown_default_executor):
            try:
                loop.run_until_complete(shutdown())
            except Exception:  # pragma: no cover - teardown best effort
                pass
        asyncio.set_event_loop(None)
        loop.close()
