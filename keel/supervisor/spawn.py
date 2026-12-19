"""Worker creation, one implementation per platform primitive.

Two backends with the same contract:

``ForkSpawner`` (POSIX)
    ``os.fork()``. The child inherits the listening socket and both channel
    sockets for free, so there is no serialization at all. The child must close
    the master's ends and the master's wakeup pipe, or a worker crash would keep
    the master's self-pipe alive and the master's ``select`` would never see a
    clean shutdown.

``ProcessSpawner`` (Windows)
    ``multiprocessing`` with the *spawn* start method, passing the listening
    socket and channel sockets as arguments (multiprocessing duplicates the
    handles). Consequences, all of them user visible:

    * the application must be given as an import string - an app *object*
      cannot be pickled in the general case;
    * ``--preload`` is meaningless (there is no fork to amortize) and is
      downgraded with a warning;
    * children are created with ``daemon=True``, which is the Windows
      equivalent of ``PR_SET_PDEATHSIG``: nobody else will reap them if the
      master disappears.

Neither backend may raise on a dead child: the arbiter treats "the pid is
already gone" as a race it must tolerate, not as an error.
"""

from __future__ import annotations

import os
import socket
import sys
import traceback
from dataclasses import dataclass
from typing import Any, Iterable

from keel._platform import can_fork, send_signal, set_parent_death_signal
from keel.errors import ExitCode
from keel.supervisor.control import Peer

__all__ = [
    "ExitInfo",
    "ProcessSpawner",
    "SpawnResult",
    "Spawner",
    "WorkerSpec",
    "create_spawner",
]


@dataclass(frozen=True)
class WorkerSpec:
    """Everything a worker needs, in a form that survives pickling."""

    wid: int
    generation: int
    config: dict[str, Any]
    config_path: str | None
    app: str | None
    master_pid: int


@dataclass(frozen=True)
class ExitInfo:
    pid: int
    exit_code: int | None
    signal: int | None

    @property
    def ok(self) -> bool:
        return self.exit_code == 0 and self.signal is None


@dataclass
class SpawnResult:
    pid: int
    ctl: Peer
    hb: Peer
    process: Any = None

    def close(self) -> None:
        self.ctl.close()
        self.hb.close()


class Spawner:
    supports_preload = False

    def __init__(self, listener: socket.socket | tuple[socket.socket, ...], config) -> None:
        self.listener = listener if isinstance(listener, tuple) else (listener,)
        self.config = config
        self._closing: set[int] = set()

    # ---- fd hygiene ----------------------------------------------------
    def register_close_fd(self, fd: int) -> None:
        """Mark a master-owned descriptor as 'must not survive fork'."""
        self._closing.add(fd)

    def forget_close_fd(self, fd: int) -> None:
        self._closing.discard(fd)

    def _close_in_child(self, keep: Iterable[int] = ()) -> None:
        """Close every descriptor the master owns, except ``keep``.

        The registry only holds descriptors that are *currently open* in the
        master: the arbiter calls :meth:`forget_close_fd` when it closes a
        worker's channel. Without that the registry would accumulate stale
        numbers, the kernel would reuse them for a later worker's channel, and
        this loop would close the child's own lifeline.
        """
        keep = set(keep)
        for fd in self._closing:
            if fd in keep:
                continue
            try:
                os.close(fd)
            except OSError:
                pass

    # ---- contract ------------------------------------------------------
    def spawn(self, spec: WorkerSpec, app_obj: Any = None) -> SpawnResult:
        raise NotImplementedError

    def reap(self) -> list[ExitInfo]:
        raise NotImplementedError

    def try_wait(self, pid: int) -> ExitInfo | None:
        """Non-blocking status check for a single child, if it has exited."""
        raise NotImplementedError

    def terminate(self, pid: int) -> None:
        """Unconditional kill (SIGKILL equivalent)."""
        raise NotImplementedError

    def interrupt(self, pid: int) -> None:
        """Polite termination (SIGTERM equivalent)."""
        raise NotImplementedError

    def probe(self, pid: int) -> bool:
        """Ask for a state dump. Returns False when unsupported."""
        return False

    def close(self) -> None:
        pass


def _decode_status(pid: int, status: int) -> ExitInfo:
    if os.WIFSIGNALED(status):
        return ExitInfo(pid, None, os.WTERMSIG(status))
    if os.WIFEXITED(status):
        return ExitInfo(pid, os.WEXITSTATUS(status), None)
    return ExitInfo(pid, None, None)  # pragma: no cover - stopped/continued


def _reset_signal_handlers() -> None:
    """Restore default handlers in the child.

    The master's handlers append to a deque and poke its self-pipe. In the
    child both are inherited objects that no longer mean anything, and a
    SIGTERM delivered before asyncio installs its own handler would land there
    and be silently swallowed.
    """
    import signal

    for sig in (
        signal.SIGTERM,
        signal.SIGINT,
        signal.SIGHUP,
        getattr(signal, "SIGQUIT", None),
        getattr(signal, "SIGUSR1", None),
        getattr(signal, "SIGUSR2", None),
        getattr(signal, "SIGWINCH", None),
    ):
        if sig is None:
            continue
        try:
            signal.signal(sig, signal.SIG_DFL)
        except (ValueError, OSError):  # pragma: no cover
            pass


class ForkSpawner(Spawner):
    supports_preload = True

    def spawn(self, spec: WorkerSpec, app_obj: Any = None) -> SpawnResult:
        ctl_m, ctl_c = socket.socketpair()
        hb_m, hb_c = socket.socketpair()
        for sock in (ctl_m, ctl_c, hb_m, hb_c):
            sock.setblocking(False)

        # Each side must close the other's ends, or EOF never happens on either
        # side and the master can never tell a dead worker from a quiet one.
        pid = os.fork()
        if pid == 0:  # pragma: no cover - runs in the child process
            code = 1
            try:
                # Close the master's ends of *this* channel first: a surviving
                # write end here would keep the master's reader open forever
                # after the worker exits.
                ctl_m.close()
                hb_m.close()
                # Everything else the master owns (its self-pipe, other
                # workers' channel ends) must not leak into the child.
                self._close_in_child(
                    keep=(ctl_c.fileno(), hb_c.fileno(), *(sock.fileno() for sock in self.listener))
                )
                _reset_signal_handlers()
                set_parent_death_signal()
                if os.getppid() != spec.master_pid:
                    # The master died between fork() and prctl(). Continuing
                    # would leave an orphan serving traffic forever.
                    os._exit(int(ExitCode.MASTER_LOST))
                from keel.runtime.worker import worker_main

                code = worker_main(spec, app_obj, self.listener, ctl_c, hb_c)
            except BaseException:  # pragma: no cover - child crash
                traceback.print_exc()
                code = 1
            finally:
                os._exit(code if isinstance(code, int) else 1)

        ctl_c.close()
        hb_c.close()
        self.register_close_fd(ctl_m.fileno())
        self.register_close_fd(hb_m.fileno())
        result = SpawnResult(
            pid=pid,
            ctl=Peer(ctl_m, name=f"w{spec.wid}.ctl"),
            hb=Peer(hb_m, name=f"w{spec.wid}.hb"),
        )
        return result

    def reap(self) -> list[ExitInfo]:
        out: list[ExitInfo] = []
        while True:
            try:
                pid, status = os.waitpid(-1, os.WNOHANG)
            except ChildProcessError:
                # No children left. Normal during shutdown.
                break
            except OSError:  # pragma: no cover
                break
            if pid == 0:
                break
            out.append(_decode_status(pid, status))
        return out

    def terminate(self, pid: int) -> None:
        send_signal(pid, 9)

    def try_wait(self, pid: int) -> ExitInfo | None:
        try:
            wpid, status = os.waitpid(pid, os.WNOHANG)
        except ChildProcessError:
            return None
        if wpid == 0:
            return None
        return _decode_status(pid, status)

    def interrupt(self, pid: int) -> None:
        import signal

        send_signal(pid, signal.SIGTERM)

    def probe(self, pid: int) -> bool:
        import signal

        sig = getattr(signal, "SIGUSR1", None)
        if sig is None:
            return False
        return send_signal(pid, sig)


def worker_process_entry(spec: WorkerSpec, listener, ctl, hb) -> None:  # pragma: no cover
    """Spawn target for the Windows backend (must be importable by name)."""
    import os

    code = 1
    try:
        from keel.runtime.worker import worker_main

        code = worker_main(spec, None, listener, ctl, hb)
    except BaseException:
        traceback.print_exc()
    finally:
        os._exit(code if isinstance(code, int) else 1)


class ProcessSpawner(Spawner):

    def __init__(self, listener: socket.socket | tuple[socket.socket, ...], config) -> None:
        super().__init__(listener, config)
        import multiprocessing

        self._mp = multiprocessing
        self._ctx = multiprocessing.get_context("spawn")
        self._procs: dict[int, Any] = {}

    def spawn(self, spec: WorkerSpec, app_obj: Any = None) -> SpawnResult:
        ctl_m, ctl_c = socket.socketpair()
        hb_m, hb_c = socket.socketpair()
        for sock in (ctl_m, ctl_c, hb_m, hb_c):
            sock.setblocking(False)
        proc = self._ctx.Process(
            target=worker_process_entry,
            args=(spec, self.listener, ctl_c, hb_c),
            name=f"keel-worker-{spec.wid}",
            daemon=True,
        )
        proc.start()
        ctl_c.close()
        hb_c.close()
        assert proc.pid is not None
        self._procs[proc.pid] = proc
        return SpawnResult(
            pid=proc.pid,
            ctl=Peer(ctl_m, name=f"w{spec.wid}.ctl"),
            hb=Peer(hb_m, name=f"w{spec.wid}.hb"),
            process=proc,
        )

    def reap(self) -> list[ExitInfo]:
        out: list[ExitInfo] = []
        for pid, proc in list(self._procs.items()):
            code = proc.exitcode
            if code is None:
                continue
            self._procs.pop(pid, None)
            try:
                proc.close()
            except (ValueError, OSError):  # pragma: no cover
                pass
            if code < 0:
                out.append(ExitInfo(pid, None, -code))
            else:
                out.append(ExitInfo(pid, code, None))
        return out

    def terminate(self, pid: int) -> None:
        proc = self._procs.get(pid)
        if proc is not None:
            try:
                proc.terminate()
                return
            except Exception:  # pragma: no cover - already gone
                pass
        send_signal(pid, 9)

    def try_wait(self, pid: int) -> ExitInfo | None:
        proc = self._procs.get(pid)
        if proc is None:
            return None
        code = proc.exitcode
        if code is None:
            return None
        self._procs.pop(pid, None)
        try:
            proc.close()
        except (ValueError, OSError):  # pragma: no cover
            pass
        if code < 0:
            return ExitInfo(pid, None, -code)
        return ExitInfo(pid, code, None)

    def interrupt(self, pid: int) -> None:
        proc = self._procs.get(pid)
        if proc is not None:
            try:
                proc.terminate()
                return
            except Exception:  # pragma: no cover
                pass
        self.terminate(pid)

    def close(self) -> None:
        for pid, proc in list(self._procs.items()):
            try:
                if proc.is_alive():
                    proc.terminate()
                proc.join(1.0)
                proc.close()
            except Exception:  # pragma: no cover
                pass
        self._procs.clear()


def create_spawner(listener: socket.socket | tuple[socket.socket, ...], config) -> Spawner:
    if can_fork():
        return ForkSpawner(listener, config)
    if sys.platform == "win32":
        return ProcessSpawner(listener, config)
    raise RuntimeError(  # pragma: no cover - neither fork nor Windows
        "this platform supports neither fork() nor multiprocessing spawn"
    )


def close_peer_safely(peer: Peer | None) -> None:
    if peer is not None:
        peer.close()
