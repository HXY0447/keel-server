"""Worker process entry point.

A worker is a single-threaded asyncio process that owns one inherited listening
socket. Everything it needs from the outside arrives on two sockets:

* the *heartbeat* channel, write-only: HELLO, READY, HEARTBEAT, DRAIN_ACK;
* the *control* channel, read-only: DRAIN, SHUTDOWN_NOW, CONFIG_UPDATE.

Both are non-blocking, so a wedged master can never stall a request. The worker
does not wait for acknowledgements of anything it sends - a request/response
protocol between supervisor and worker is a deadlock waiting to happen (the
master might be the one that is stuck).

Shutdown ordering is the part that must not be improvised:

    control DRAIN -> stop accepting -> drain connections within the *master's*
    remaining budget -> lifespan.shutdown -> final heartbeat -> os._exit()

The worker always finishes before the master's SIGKILL deadline: the master
sends ``deadline_ms`` in the DRAIN frame and the worker shaves a small safety
margin off it, so a slow drain produces a log line rather than a silent kill.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
import time
from typing import Any

from keel._platform import ignore_console_events
from keel.config.snapshot import Config
from keel.errors import AppStartupError, BindError, ExitCode, KeelError
from keel.importer import import_app
from keel.log import get_logger, set_log_prefix, setup_logging
from keel.obs.snapshot import encode_snapshot
from keel.runtime import loop as event_loop
from keel.runtime.health import LoopLagMonitor, rss_kb
from keel.runtime.server import Server
from keel.supervisor.control import (
    Frame,
    FrameDecoder,
    Heartbeat,
    HeartbeatState,
    Message,
    Peer,
    heartbeat_payload,
)

log = get_logger("runtime.worker")


def _signal_name(signum) -> str:
    import signal as _signal

    try:
        return _signal.Signals(int(signum)).name
    except (ValueError, TypeError):  # pragma: no cover - platform specific
        return f"signal {signum}"

PROTO_VERSION = 1
#: Loop lag above which the heartbeat sets the "lagging" flag. 50 ms is already
#: visible to clients; the heartbeat timeout is orders of magnitude larger, so
#: this flag is for diagnosis rather than for triggering a restart.
LAG_THRESHOLD_MS = 50
#: Fraction of the master's drain budget the worker is allowed to use. The rest
#: is headroom for the final flush before the master's SIGKILL lands.
DRAIN_SAFETY = 0.9
#: Ceiling for one metrics frame. Well under ``MAX_PAYLOAD`` because the frame
#: carries the JSON envelope too; beyond this the snapshot is truncated.
_MAX_SNAPSHOT_BYTES = 48 * 1024


def worker_main(
    spec,
    app_obj: Any,
    listener,
    ctl_sock,
    hb_sock,
) -> int:
    """Process-level entry. Returns the exit code; the caller must ``_exit``."""
    cfg = config_from_spec(spec)
    setup_logging(cfg.log_level)
    set_log_prefix(f"w{spec.wid}/{os.getpid()}")
    # A console control event is broadcast to the whole console. The master
    # translates it into a drain on the control channel; a worker that also
    # reacts would shorten its own drain (or skip it) and race the master.
    ignore_console_events()
    try:
        return _run(
            _serve(spec, cfg, app_obj, listener, ctl_sock, hb_sock),
            shared_listener=listener is not None,
            choice=cfg.loop,
        )
    except KeyboardInterrupt:  # pragma: no cover - interactive
        return int(ExitCode.OK)
    except KeelError as exc:
        log.error("worker configuration failed: %s", exc)
        return int(exc.exit_code)
    except BaseException:
        log.exception("worker terminated by an unhandled error")
        return int(ExitCode.FATAL)


def _run(coro, *, shared_listener: bool, choice: str = "auto") -> int:
    """Drive ``coro`` on the loop this configuration asks for.

    The Windows acceptor keeps the shared listener outside the worker's IOCP.
    """
    return event_loop.run(coro, choice=choice, shared_listener=shared_listener)


def config_from_spec(spec) -> Config:
    cfg = Config(**spec.config)
    if spec.config_path:
        from pathlib import Path

        cfg = cfg.merge(config_path=Path(spec.config_path))
    return cfg


async def _serve(spec, cfg: Config, app_obj: Any, listener, ctl_sock, hb_sock) -> int:
    loop = asyncio.get_running_loop()
    # Never trust the inherited blocking state. On Windows the socket is
    # duplicated into the child by multiprocessing, which restores the handle
    # but not the Python-level timeout; a socket that *reports* blocking makes
    # loop.sock_recv() block the whole loop instead of registering a reader,
    # and the worker then ignores DRAIN frames and heartbeats alike.
    for sock in (ctl_sock, hb_sock):
        sock.setblocking(False)
    log.debug(
        "channels: ctl local=%r peer=%r | hb local=%r peer=%r",
        ctl_sock.getsockname(),
        ctl_sock.getpeername(),
        hb_sock.getsockname(),
        hb_sock.getpeername(),
    )
    hb = Peer(hb_sock, name=f"w{spec.wid}.hb")
    ctl = Peer(ctl_sock, name=f"w{spec.wid}.ctl")

    _send(hb, Message.HELLO, {
        "proto": PROTO_VERSION,
        "wid": spec.wid,
        "generation": spec.generation,
        "pid": os.getpid(),
        "python": sys.version.split()[0],
    })

    try:
        if app_obj is None and spec.app is not None:
            app_obj = import_app(spec.app, interface=cfg.interface)
        runtime = WorkerRuntime(spec, cfg, app_obj, listener, ctl, hb, loop)
    except KeelError as exc:
        log.error("cannot start worker: %s", exc)
        _send(hb, Message.BOOT_FAILED, {
            "wid": spec.wid,
            "pid": os.getpid(),
            "error": str(exc),
            "exit_code": int(exc.exit_code),
        })
        hb.flush()
        return int(exc.exit_code)
    return await runtime.run()


class WorkerRuntime:
    def __init__(self, spec, cfg: Config, app: Any, listener, ctl: Peer, hb: Peer, loop) -> None:
        self.spec = spec
        self.cfg = cfg
        self.loop = loop
        self.server = Server(
            cfg, app, listener=listener, worker_label=f"w{spec.wid}"
        )
        self.ctl = ctl
        self.hb = hb
        self.ctl_sock = ctl.sock
        self._decoder = FrameDecoder()
        self._monitor = LoopLagMonitor(loop, interval=min(0.1, cfg.heartbeat_interval / 4))
        self._stop = asyncio.Event()
        self._stop_reason = ""
        self._state = HeartbeatState.BOOTING
        self._heartbeat_changed = asyncio.Event()
        self._seq = 0
        self._tasks: list[asyncio.Task] = []
        self._drain_deadline: float | None = None
        self._master_lost = False
        self._started_at = time.monotonic()

    async def run(self) -> int:
        self._install_signals()
        self._monitor.start()
        self._tasks = [
            self.loop.create_task(self._heartbeat_loop(), name="keel-hb"),
            self.loop.create_task(self._control_loop(), name="keel-ctl"),
            self.loop.create_task(self._parent_watchdog(), name="keel-watch"),
        ]

        try:
            await self.server.start()
        except AppStartupError as exc:
            log.error("application startup failed: %s", exc)
            self._boot_failed(str(exc), ExitCode.WORKER_BOOT)
            await self._teardown_tasks()
            return int(ExitCode.WORKER_BOOT)
        except BindError as exc:
            log.error("%s", exc)
            self._boot_failed(str(exc), ExitCode.BIND)
            await self._teardown_tasks()
            return int(ExitCode.BIND)
        except Exception as exc:  # pragma: no cover - defensive
            log.exception("worker failed to start")
            self._boot_failed(str(exc), ExitCode.WORKER_BOOT)
            await self._teardown_tasks()
            return int(ExitCode.WORKER_BOOT)

        self._state = HeartbeatState.READY
        _send(self.hb, Message.READY, {
            "wid": self.spec.wid,
            "pid": os.getpid(),
            "boot_ms": int((time.monotonic() - self._started_at) * 1000),
        })
        log.info(
            "worker ready in %dms (pid=%d)",
            int((time.monotonic() - self._started_at) * 1000),
            os.getpid(),
        )

        await self._stop.wait()
        return await self._drain()

    # ---- shutdown ------------------------------------------------------
    async def _drain(self) -> int:
        self._state = HeartbeatState.DRAINING
        _send(self.hb, Message.DRAIN_ACK, {
            "wid": self.spec.wid,
            "inflight": self.server.inflight,
            "conns": self.server.connections,
            "reason": self._stop_reason,
        })

        budget = self.cfg.graceful_timeout
        if self._drain_deadline is not None:
            remaining = self._drain_deadline - time.monotonic()
            budget = max(0.0, remaining) * DRAIN_SAFETY
        began = time.monotonic()
        clean = await self.server.shutdown(timeout=budget)
        took = time.monotonic() - began

        await self._monitor.stop()
        await self._teardown_tasks()
        # Hand over the final numbers before the channel closes: the master
        # folds them into `retired`, which is what keeps counters monotonic
        # across this worker's death.
        self._send_metrics(None, final=True)
        # Best effort: the master may already be gone.
        self.hb.flush()

        if self._master_lost:
            log.warning("exiting: supervisor is gone")
            return int(ExitCode.MASTER_LOST)
        if not clean:
            log.warning(
                "drain exceeded %.2fs, %d connection(s) forced closed",
                took,
                self.server.forced_close,
            )
            return int(ExitCode.DRAIN_TIMEOUT)
        log.info("drained in %.2fs", took)
        return int(ExitCode.OK)

    def _boot_failed(self, error: str, code: ExitCode) -> None:
        _send(self.hb, Message.BOOT_FAILED, {
            "wid": self.spec.wid,
            "pid": os.getpid(),
            "error": error,
            "exit_code": int(code),
        })
        self.hb.flush()

    async def _teardown_tasks(self) -> None:
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            try:
                await task
            except (asyncio.CancelledError, Exception):  # pragma: no cover
                pass
        self._tasks = []

    # ---- signals -------------------------------------------------------
    def _install_signals(self) -> None:
        # SIGBREAK is the only interactive stop signal Windows has; without a
        # handler its default action is immediate termination, which would skip
        # the drain entirely.
        stop_signals = [signal.SIGTERM, signal.SIGINT]
        sigbreak = getattr(signal, "SIGBREAK", None)
        if sigbreak is not None:
            stop_signals.append(sigbreak)
        for sig in stop_signals:
            try:
                self.loop.add_signal_handler(sig, self._on_stop_signal, sig)
            except (NotImplementedError, RuntimeError, AttributeError, ValueError):
                # Windows proactor/selector loops: fall back to a plain handler.
                try:
                    signal.signal(
                        sig,
                        lambda s, _f: self.loop.call_soon_threadsafe(
                            self._on_stop_signal, s
                        ),
                    )
                except (ValueError, OSError) as exc:  # pragma: no cover
                    # The master drains us over the control channel, so this
                    # only affects signals sent to the worker directly.
                    log.warning(
                        "worker cannot handle %s: %s (it can still be drained "
                        "by the supervisor)",
                        _signal_name(sig),
                        exc,
                    )
        usr1 = getattr(signal, "SIGUSR1", None)
        if usr1 is not None:
            try:
                self.loop.add_signal_handler(usr1, self._dump_state)
            except (NotImplementedError, RuntimeError) as exc:  # pragma: no cover
                log.debug("SIGUSR1 state dump is unavailable here (%s)", exc)

    def _on_stop_signal(self, signum: int) -> None:
        if not self._stop.is_set():
            self._stop_reason = f"signal {signum}"
            log.info("received signal %s, draining", signum)
            self._stop.set()

    def _dump_state(self) -> None:  # pragma: no cover - diagnostic
        log.warning(
            "state dump: state=%s inflight=%d conns=%d lag=%dms rss=%dKiB hb_seq=%d",
            self._state.name,
            self.server.inflight,
            self.server.connections,
            self._monitor.current,
            rss_kb(),
            self._seq,
        )

    # ---- control channel -----------------------------------------------
    async def _control_loop(self) -> None:
        log.debug("control channel reader started")
        while True:
            try:
                data = await self.loop.sock_recv(self.ctl_sock, 1 << 16)
            except asyncio.CancelledError:
                raise
            except (ConnectionResetError, OSError):
                data = b""
            if not data:
                self._on_master_lost()
                return
            log.debug("ctl recv %d bytes", len(data))
            try:
                frames = self._decoder.feed(data)
            except Exception as exc:
                log.error("control channel corrupted: %s", exc)
                self._on_master_lost()
                return
            for frame in frames:
                log.debug("control frame 0x%02x", frame.kind)
                self._handle_control(frame)

    def _handle_control(self, frame: Frame) -> None:
        if frame.kind == Message.DRAIN:
            payload = _safe_json(frame)
            deadline_ms = payload.get("deadline_ms")
            if isinstance(deadline_ms, (int, float)):
                self._drain_deadline = time.monotonic() + max(0.0, deadline_ms / 1000.0)
            if not self._stop.is_set():
                self._stop_reason = str(payload.get("reason", "drain"))
                log.info("drain requested (%s)", self._stop_reason)
                self._stop.set()
        elif frame.kind == Message.SHUTDOWN_NOW:
            log.warning("shutdown_now: abandoning in-flight work")
            self._drain_deadline = time.monotonic()
            self._stop.set()
        elif frame.kind == Message.COLLECT:
            self._send_metrics(_safe_json(frame).get("id"))
        elif frame.kind == Message.CONFIG:
            self._apply_config(frame)
        elif frame.kind == Message.REOPEN_LOG:
            self.server.reopen_logs()
        else:
            log.debug("ignoring control frame 0x%02x", frame.kind)

    # ---- configuration updates ------------------------------------
    def _apply_config(self, frame) -> None:
        """Adopt a HOT-W configuration snapshot without restarting anything.

        Only fields the master classified as HOT-W arrive here, but this does not
        trust that: it builds a whole new snapshot and hands it to the server,
        which is the same object the request path reads. In-flight requests keep
        the values they already captured; new ones see the new numbers.
        """
        payload = _safe_json(frame)
        raw = payload.get("config")
        version = payload.get("version")
        ack = {"version": version, "pid": os.getpid()}
        try:
            fresh = Config(**raw)
            fresh.validate()
            if (payload.get("reload_tls")
                    and fresh.tls_certfile == self.cfg.tls_certfile
                    and fresh.tls_keyfile == self.cfg.tls_keyfile):
                self.server.reload_certificates()
            self.server.apply_config(fresh)
        except Exception as exc:
            log.error("cannot apply worker configuration v%s: %s", version, exc)
            ack["error"] = str(exc)[:512]
        else:
            if self.cfg.heartbeat_interval != fresh.heartbeat_interval:
                self._heartbeat_changed.set()
            self.cfg = fresh
        try:
            self.hb.send_json(Message.CONFIG_ACK, ack)
        except Exception as exc:  # pragma: no cover - channel gone
            log.debug("cannot acknowledge the configuration update: %s", exc)

    # ---- metrics -------------------------------------------------------
    def _send_metrics(self, collect_id, *, final: bool = False) -> None:
        """Answer a scrape with this worker's snapshot.

        Serialised on the loop on purpose: it is a copy of a few hundred samples,
        and doing it in a thread would need a lock shared with the hot path for
        no real gain. If the payload would not fit one frame, whole families are
        dropped and the master marks the scrape as partial.
        """
        snapshot = self.server.metrics.export()
        payload: dict = {"id": collect_id, "wid": self.spec.wid}
        if final:
            payload["final"] = True
        payload["snapshot"] = encoded = encode_snapshot(snapshot)
        # Size the wire bytes, including JSON escapes and variable-length
        # labels. Counting series alone can underestimate a frame by orders
        # of magnitude and lose the entire scrape.
        wire = json.dumps(payload, separators=(",", ":")).encode()
        if len(wire) > _MAX_SNAPSHOT_BYTES:
            encoded["t"] = True
            families = encoded["f"]
            sizes = [len(json.dumps(f, separators=(",", ":"))) for f in families]
            size = len(wire)
            for index in sorted(range(len(sizes)), key=sizes.__getitem__, reverse=True):
                if size <= _MAX_SNAPSHOT_BYTES:
                    break
                size -= sizes[index]
                families[index] = None
            encoded["f"] = [f for f in families if f is not None]
            wire = json.dumps(payload, separators=(",", ":")).encode()
        try:
            self.hb.send(Message.METRICS, wire)
        except Exception as exc:  # pragma: no cover - channel full
            log.warning("cannot send the metrics snapshot: %s", exc)
            return
        if encoded["t"]:
            log.warning("metrics snapshot truncated to fit one IPC frame")

    def _on_master_lost(self) -> None:
        if self._master_lost:
            return
        self._master_lost = True
        log.warning("control channel closed by supervisor")
        if not self._stop.is_set():
            self._stop_reason = "master_lost"
            self._stop.set()

    # ---- heartbeat -----------------------------------------------------
    async def _heartbeat_loop(self) -> None:
        while True:
            # Wake immediately when a shorter interval takes effect, even
            # if the previous interval would keep us asleep for many seconds.
            try:
                async with asyncio.timeout(self.cfg.heartbeat_interval):
                    await self._heartbeat_changed.wait()
            except TimeoutError:
                pass
            self._heartbeat_changed.clear()
            self._send_heartbeat()

    def _send_heartbeat(self) -> None:
        lag_ms = self._monitor.take()
        flags = 0x01 if lag_ms >= LAG_THRESHOLD_MS else 0
        # at_capacity(), not a bare comparison: max_connections = 0 means
        # unlimited and must not read as "always full".
        if self.server.at_capacity:
            flags |= 0x04  # accept paused / saturated
        if self.server.threadpool_saturated:
            flags |= 0x02  # every WSGI thread is busy
        hb = Heartbeat(
            seq=self._seq,
            state=int(self._state),
            flags=flags,
            inflight=self.server.inflight,
            loop_lag_ms=lag_ms,
            rss_kb=rss_kb(),
        )
        self._seq += 1
        # Droppable: if the master stopped reading, the frame is lost rather
        # than growing an unbounded queue in the worker. The master notices the
        # silence on its own timer.
        self.hb.send(Message.HEARTBEAT, heartbeat_payload(hb), droppable=True)

    # ---- parent watchdog -----------------------------------------------
    async def _parent_watchdog(self) -> None:
        """Detect the master disappearing without closing the channels.

        The control-channel EOF is the primary signal; this covers the case
        where the master is alive but has been re-parented away from us (an
        intermediate shell exiting, or a PID-namespace boundary). Two
        consecutive mismatches are required so that a transient ``getppid``
        oddity does not kill a healthy worker.
        """
        misses = 0
        while True:
            await asyncio.sleep(self.cfg.heartbeat_interval)
            if os.getppid() != self.spec.master_pid:
                misses += 1
                if misses >= 2:
                    log.warning(
                        "parent pid changed (%d != %d), exiting",
                        os.getppid(),
                        self.spec.master_pid,
                    )
                    self._on_master_lost()
                    return
            else:
                misses = 0


def _send(peer: Peer, kind: int, payload: dict) -> None:
    try:
        peer.send_json(kind, payload)
    except Exception as exc:  # pragma: no cover - channel full
        log.error("cannot send frame 0x%02x: %s", kind, exc)


def _safe_json(frame: Frame) -> dict:
    try:
        return frame.json()
    except Exception:
        return {}


__all__ = ["worker_main", "config_from_spec", "PROTO_VERSION"]
