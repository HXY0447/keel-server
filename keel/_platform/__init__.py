"""Thin platform shims for supervision.

Everything here is best-effort and must degrade to a no-op rather than raise:
the supervisor has to keep working on platforms where these primitives are
missing, only with weaker orphan protection.
"""

from __future__ import annotations

import ctypes
import ctypes.util
import os
import signal
import sys

__all__ = [
    "can_fork",
    "ignore_console_events",
    "set_parent_death_signal",
    "send_signal",
    "process_alive",
    "signal_name",
]

_IS_WINDOWS = sys.platform == "win32"
_IS_LINUX = sys.platform.startswith("linux")

_PR_SET_PDEATHSIG = 1
_libc = None
_ctrl_handler = None


def can_fork() -> bool:
    return hasattr(os, "fork")


def _prctl(option: int, arg: int) -> int:
    global _libc
    if _libc is None:
        name = ctypes.util.find_library("c") or "libc.so.6"
        _libc = ctypes.CDLL(name, use_errno=True)
    return _libc.prctl(option, arg, 0, 0, 0)


def set_parent_death_signal(sig: int = signal.SIGTERM) -> bool:
    """Ask the kernel to signal this process when its parent dies.

    Linux only. Returns whether the request was applied. The caller still needs
    the ``getppid()`` poll because this does not cover a *stopped* parent.
    """
    if not _IS_LINUX:
        return False
    try:
        return _prctl(_PR_SET_PDEATHSIG, int(sig)) == 0
    except Exception:  # pragma: no cover - exotic libc / seccomp
        return False


def send_signal(pid: int, sig: int) -> bool:
    """Deliver ``sig`` to ``pid``, returning False if the process is gone."""
    if pid <= 0:
        return False
    try:
        os.kill(pid, sig)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:  # pragma: no cover - should not happen for children
        return False
    except OSError:  # pragma: no cover
        return False


def ignore_console_events() -> bool:
    """Make this process ignore Ctrl-C / Ctrl-Break from the console.

    A console control event is delivered to *every* process attached to the
    console, not to one process. In a supervised deployment the master owns the
    shutdown decision, so a worker that reacts on its own races the master's
    drain (and, worse, may be killed before it has a chance to finish in-flight
    requests). The worker still stops when the master tells it to, and the
    control channel closing is the backstop.

    Returns whether the request was applied.
    """
    global _ctrl_handler
    if not _IS_WINDOWS:
        return False
    try:  # pragma: no cover - Windows only
        from ctypes import wintypes

        ctrl_c, ctrl_break = 0, 1
        prototype = ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.DWORD)
        if _ctrl_handler is None:
            # The callback must stay reachable: ctypes does not keep it alive,
            # and a collected trampoline would be a use-after-free in the
            # kernel's handler dispatch.
            _ctrl_handler = prototype(lambda event: event in (ctrl_c, ctrl_break))
        # Registered after Python's own handler, so LIFO dispatch reaches this
        # one first and returning TRUE stops the event from becoming a signal.
        return bool(ctypes.windll.kernel32.SetConsoleCtrlHandler(_ctrl_handler, True))
    except Exception:  # pragma: no cover
        return False


def process_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if _IS_WINDOWS:  # pragma: no cover - exercised on Windows only
        # os.kill(pid, 0) raises on Windows for *any* signal argument, so we
        # cannot use the POSIX probe. ``ctypes`` keeps this dependency-free.
        return _win_alive(pid)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:  # pragma: no cover
        return True
    return True


def _win_alive(pid: int) -> bool:  # pragma: no cover - Windows only
    import ctypes

    PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
    STILL_ACTIVE = 259
    kernel32 = ctypes.windll.kernel32
    handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
    if not handle:
        return False
    try:
        code = ctypes.c_ulong()
        if not kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
            return False
        return code.value == STILL_ACTIVE
    finally:
        kernel32.CloseHandle(handle)


def signal_name(sig: int | None) -> str:
    if sig is None:
        return "none"
    try:
        return signal.Signals(sig).name
    except (ValueError, AttributeError):
        return f"signal {sig}"
