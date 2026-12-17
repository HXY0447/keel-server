"""Signal handling for the Master.

Signal handlers must be re-entrant and must not allocate unbounded memory: a
handler can fire while the interpreter is in the middle of anything, including
another handler. The pattern used here is the standard one:

* the handler only appends the signal number to a bounded deque and writes one
  byte to a socketpair, which makes the master loop's ``select`` return;
* the master loop then reads the socket *dry* and drains the deque at a safe
  point.

Reading the socket dry matters: ``select`` is level-triggered, so leaving a byte
in the buffer makes the next ``select`` return immediately, forever.

Signals are also coalesced per kind. ``SIGTERM`` arriving three times is one
shutdown, and a burst of ``SIGHUP`` (editors love to write a file three times)
must not queue three reloads.
"""

from __future__ import annotations

import signal
import socket
from collections import deque
from typing import Iterable

from keel.log import get_logger

log = get_logger("supervisor.signals")

__all__ = ["SignalHub"]


def _signal_name(signum: int) -> str:
    try:
        return signal.Signals(signum).name
    except ValueError:  # pragma: no cover - platform specific number
        return f"signal {signum}"


def _default_signals() -> list[int]:
    names = (
        "SIGTERM",
        "SIGINT",
        "SIGQUIT",
        "SIGHUP",
        "SIGCHLD",
        "SIGUSR1",
        "SIGUSR2",
        "SIGTTIN",
        "SIGTTOU",
        "SIGWINCH",
        "SIGBREAK",
    )
    out = []
    for name in names:
        sig = getattr(signal, name, None)
        if sig is not None:
            out.append(int(sig))
    return out


class SignalHub:
    def __init__(
        self,
        signals: Iterable[int] | None = None,
        *,
        max_pending: int = 64,
    ) -> None:
        self._signals = list(_default_signals() if signals is None else signals)
        self._pending: deque[int] = deque(maxlen=max_pending)
        self._old: dict[int, object] = {}
        self._read, self._write = socket.socketpair()
        for sock in (self._read, self._write):
            sock.setblocking(False)
        self.overflowed = 0
        self._installed = False

    # ---- lifecycle -----------------------------------------------------
    @property
    def wakeup(self) -> socket.socket:
        return self._read

    @property
    def fds(self) -> tuple[int, int]:
        """Both descriptor numbers, for the fork-time close list."""
        return self._read.fileno(), self._write.fileno()

    @property
    def installed(self) -> bool:
        return self._installed

    def install(self) -> None:
        if self._installed:
            return
        for sig in self._signals:
            try:
                self._old[sig] = signal.getsignal(sig)
                signal.signal(sig, self._handle)
            except (ValueError, OSError, RuntimeError) as exc:
                # Not the main thread, or the signal does not exist here. Say
                # so: "SIGHUP does nothing" is otherwise indistinguishable from
                # "the reload is broken".
                log.warning(
                    "cannot handle %s: %s; a %s sent to this process will "
                    "use the default action",
                    _signal_name(sig),
                    exc,
                    _signal_name(sig),
                )
                continue
        self._installed = True

    def close(self) -> None:
        if self._installed:
            for sig, old in self._old.items():
                try:
                    signal.signal(sig, old)  # type: ignore[arg-type]
                except (ValueError, OSError, RuntimeError) as exc:  # pragma: no cover
                    log.debug("cannot restore the handler for %s: %s", _signal_name(sig), exc)
            self._old.clear()
            self._installed = False
        for sock in (self._read, self._write):
            try:
                sock.close()
            except OSError:  # pragma: no cover
                pass
        self._pending.clear()

    # ---- handler -------------------------------------------------------
    def _handle(self, signum: int, frame) -> None:  # noqa: ARG002 - stdlib API
        if len(self._pending) == self._pending.maxlen:
            self.overflowed += 1
        else:
            self._pending.append(signum)
        try:
            self._write.send(b"\x00")
        except OSError:
            # EAGAIN means the pipe already holds an unread wakeup byte, which
            # is exactly the state we want. Any other error means the master is
            # tearing down; nothing useful to do inside a signal handler.
            pass

    def _read_dry(self) -> None:
        while True:
            try:
                chunk = self._read.recv(4096)
            except BlockingIOError:
                return
            except OSError:  # pragma: no cover
                return
            if not chunk:
                return

    # ---- consumer side -------------------------------------------------
    def poll(self) -> None:
        """Consume the wakeup bytes without touching the queue."""
        self._read_dry()

    def drain(self) -> list[int]:
        """Return every queued signal, in arrival order, duplicates included.

        Deduplication is deliberately *not* done here: "second SIGINT means
        force quit" needs to see both interrupts, and the callers that want
        idempotency (TERM, CHLD) express it as a flag anyway.
        """
        self._read_dry()
        out: list[int] = []
        while self._pending:
            out.append(self._pending.popleft())
        return out
