"""The Master process.

Single-threaded by design. There is no asyncio here on purpose:

* ``fork()`` from a process that owns an event loop leaks the loop's self-pipe,
  its selector, and any executor threads into every child. Python 3.12 already
  warns about forking a multi-threaded process, and 3.14 changes the default
  start method on Linux - so the supervisor stays deliberately primitive.
* The control logic is a low-frequency state machine (a tick every 200 ms). A
  hand-written ``select`` loop over a small number of descriptors is easier to
  reason about than an implicit scheduler, and it is directly unit-testable with
  a fake spawner and a fake clock.

Tick order is significant and must not be rearranged::

    drain_signals -> reap_children -> read_pipes -> evaluate_health
                  -> execute_intents -> run_timers

Reaping before reading is what prevents the classic bug where a worker "sends
one last heartbeat and exits" and the master keeps it alive for an extra
timeout period. Splitting evaluation (pure) from execution (kills, forks) keeps
health logic testable and avoids mutating the table while iterating it.
"""

from __future__ import annotations

import errno
import math
import os
import random
import selectors
import signal
import threading
import time
from typing import Any

from keel.config.classify import diff
from keel.config.loader import build as build_config
from keel.errors import ConfigError, ExitCode, KeelError
from keel.log import get_logger, set_log_prefix, setup_logging
from keel.net.listener import close_listener, create_listeners
from keel.obs.snapshot import decode_snapshot
from keel.runtime import loop as event_loop
from keel.runtime.internal_ep import COLLECT_TIMEOUT, InternalEndpoint, MetricsProvider
from keel.supervisor import policy as pol
from keel.supervisor.control import (
    PROTO_VERSION,
    ChannelError,
    ChannelFull,
    Heartbeat,
    HeartbeatState,
    Message,
    decode_heartbeat,
)
from keel.supervisor.metrics_hub import MetricHub
from keel.supervisor.rolling import Rollout, Step
from keel.supervisor.signals import SignalHub
from keel.supervisor.spawn import Spawner, SpawnResult, WorkerSpec, create_spawner
from keel.supervisor.worker_table import WorkerHandle, WorkerState, WorkerTable
from keel.watch.watcher import ConfigWatcher

log = get_logger("supervisor.arbiter")

#: How long a worker may take to disappear after we SIGKILL it before the master
#: stops waiting. Only exceeded if the kernel is out of process slots.
_KILL_GRACE = 5.0
#: How long the SIGTERM escalation phase lasts during shutdown.
_TERM_GRACE = 2.0
#: How long a forced shutdown lets workers act on SHUTDOWN_NOW before SIGKILL.
#: Short on purpose: the operator already sent a second interrupt.
_FORCE_GRACE = 0.5
#: Polls spread across ``_FORCE_GRACE``; a count, not a deadline, so the loop
#: terminates under a clock that does not advance.
_FORCE_POLLS = 10
#: How long a worker gets to acknowledge a HOT-W update before it is reported.
_CONFIG_ACK_TIMEOUT = 2.0
#: SIGWINCH arrives in bursts while a window is dragged; log it, but not per event.
_WINCH_LOG_INTERVAL = 5.0


class Arbiter:
    def __init__(
        self,
        config,
        app: Any,
        *,
        spawner: Spawner | None = None,
        clock=time.monotonic,
        rand=random.random,
    ) -> None:
        self.cfg = config
        self.app = app
        self._clock = clock
        self._rand = rand
        self._spawner = spawner
        self._injected_spawner = spawner is not None

        self.table = WorkerTable()
        self.policy = pol.HealthPolicy.from_config(config)
        self.flaps = pol.FlapDetector(
            window=config.flap_window, threshold=config.flap_threshold
        )

        self._listeners = ()
        self._selector: selectors.BaseSelector | None = None
        self._hub: SignalHub | None = None
        self._started_at = time.monotonic()
        self._preloaded: Any = None
        self._app_ref: str | None = app if isinstance(app, str) else None

        self._stopping = False
        self._draining = False
        self._force = False
        self._stop_signals = 0
        self._exit_code = int(ExitCode.OK)
        self._fatal: str | None = None

        self._spawn_gate = 0.0
        self._consecutive_failures = 0
        self._restart_total = 0
        self._tick_overruns = 0
        self._last_mass_warning = -1e9
        self._last_winch_log = -1e9

        # ---- observability ---------------------------------------------
        self.metrics = MetricHub()
        self._endpoint: InternalEndpoint | None = None
        self._endpoint_provider = _HubProvider(self)
        self._collect_pending: dict[int, set[int]] = {}
        self._collect_deadline: dict[int, float] = {}
        self._max_snapshot_age = max(5.0, 3 * config.heartbeat_interval)

        # ---- reload   --------------------------------------------------
        #: Bumped on every accepted config change; workers record the version
        #: they started with, which is how the rollout tells old from new.
        self._config_version = 1
        self._rollout = None
        self._rollout_previous = None
        self._partial_rollout = False
        self._watcher = None
        self._reload_times: list[float] = []
        self._cooldown_until = 0.0
        self._reloads_ok = 0
        self._reload_failures: dict[str, int] = {}
        self._replaced_total = 0
        self._config_version_gauge = 1
        self._ack_deadline: dict[int, float] = {}
        self._last_reload_seconds = 0.0
        self._ack_started = 0.0
        self._sync_failed = False
        self._pending_reload: tuple[str, bool, bool] | None = None

        self.exit_code = int(ExitCode.OK)

    # ==================================================================
    # public entry
    # ==================================================================
    def run(self) -> int:
        self._started_at = time.monotonic()
        setup_logging(self.cfg.log_level)
        set_log_prefix("master")
        try:
            self._boot()
        except KeelError as exc:
            log.error("%s", exc)
            self._cleanup()
            return int(exc.exit_code)
        except OSError as exc:  # pragma: no cover - defensive
            log.error("cannot start: %s", exc)
            self._cleanup()
            return int(ExitCode.FATAL)

        try:
            self._boot_workers()
            if not self._stopping:
                self._main_loop()
        finally:
            code = self._shutdown()
        return code

    # ==================================================================
    # boot
    # ==================================================================
    def _boot(self) -> None:
        cfg = self.cfg
        self._listeners = create_listeners(cfg)
        if self._spawner is None:
            self._spawner = create_spawner(self._listeners, cfg)
        self._prepare_app()
        self._hub = SignalHub()
        self._hub.install()
        for fd in self._hub.fds:
            self._spawner.register_close_fd(fd)
        self._selector = selectors.DefaultSelector()
        self._selector.register(self._hub.wakeup, selectors.EVENT_READ, "wakeup")
        self._start_endpoint()
        self._start_watcher()
        # Once, here, rather than in every worker: "auto" is a policy, so the
        # only other evidence of what it resolved to is a debug line per worker.
        event_loop.announce(cfg.loop)
        if cfg.access_log:
            # Workers write the records; the master only owns the decision.
            log.info("access log -> %s", cfg.access_log_file or "stderr")
            if cfg.access_log_file and cfg.access_log_max_bytes and cfg.workers > 1:
                log.warning(
                    "in-process rotation with %d workers writing one file can "
                    "reorder records around a rotation; prefer logrotate + "
                    "SIGUSR1, or --workers 1 for strict ordering",
                    cfg.workers,
                )
        log.info(
            "master started (pid=%d, workers=%d, %s)",
            os.getpid(),
            cfg.workers,
            cfg.address,
        )

    def _start_watcher(self) -> None:
        certs = []
        if self.cfg.tls_certfile:
            certs.extend((self.cfg.tls_certfile, self.cfg.tls_keyfile))
            for entry in self.cfg.tls_sni:
                certs.extend((entry["certfile"], entry["keyfile"]))
        watcher = ConfigWatcher(
            self.cfg.config_path,
            dirs=self.cfg.reload_dirs,
            certificates=certs,
            interval=self.cfg.reload_interval,
            debounce=self.cfg.reload_debounce,
            clock=self._clock,
        )
        if not watcher.enabled:
            self._watcher = None
            log.debug("file watching disabled")
            return
        watcher.poll(self._clock())
        self._watcher = watcher
        log.debug(
            "watching %s (interval %.1fs, debounce %.2fs)",
            self.cfg.config_path or "configured directories",
            self.cfg.reload_interval,
            self.cfg.reload_debounce,
        )

    def _start_endpoint(self) -> None:
        """Start ``/metrics`` & co. A bind failure is a warning, never a crash."""
        try:
            self._configure_endpoint(self.cfg)
        except (OSError, ValueError, OverflowError) as exc:
            log.warning(
                "cannot bind the internal endpoint on %s (%s); "
                "metrics will not be scraped",
                self.cfg.metrics_bind,
                exc,
            )

    def _configure_endpoint(self, cfg) -> None:
        """Bind a replacement before releasing the old monitoring port."""
        bind = (cfg.metrics_bind or "").strip()
        debug = self._debug_state_dump if cfg.enable_debug_endpoints else None
        old = self._endpoint
        if not cfg.metrics_enabled or not bind or bind.lower() in ("off", "none"):
            endpoint = None
        elif old is not None and bind == self.cfg.metrics_bind.strip():
            old.set_debug_state(debug)
            return
        else:
            endpoint = InternalEndpoint(
                bind, self._endpoint_provider,
                ready=self._readyz, health=self._healthz, debug_state=debug,
                selector=self._selector, collect_timeout=COLLECT_TIMEOUT,
            )
            log.info("internal endpoint listening on %s", endpoint.address)
        if old is not None:
            old.close()
            self._collect_pending.clear()
            self._collect_deadline.clear()
        self._endpoint = endpoint

    def _prepare_app(self) -> None:
        """Decide who imports the application: the master or each worker."""
        assert self._spawner is not None
        if self.app is None:
            # [[apps]] in the config file: every worker builds its own router,
            # so there is nothing for the master to import or preload.
            if not self.cfg.apps:
                raise ConfigError(
                    "no application: pass 'module:attribute' or configure [[apps]]"
                )
            return
        if not isinstance(self.app, str):
            if not self._spawner.supports_preload:
                raise ConfigError(
                    "this platform can only supervise workers when the application "
                    "is given as 'module:attribute'; pass a string instead of an object"
                )
            self._preloaded = self.app
            return

        if not self.cfg.preload:
            return
        if not self._spawner.supports_preload:
            log.warning(
                "preload is not supported by this platform's spawner; "
                "each worker will import the application itself"
            )
            return
        if threading.active_count() > 1:
            # Forking a threaded process can deadlock on any lock held by a
            # thread that does not exist in the child.
            log.warning(
                "preload disabled: %d threads are already running in the master",
                threading.active_count(),
            )
            return

        from keel.importer import import_app

        self._preloaded = import_app(self.app, interface=self.cfg.interface)
        log.info("application preloaded in master")

    def _boot_workers(self) -> None:
        self._fill_capacity()
        deadline = self._clock() + self.cfg.boot_timeout
        while True:
            self._poll_once(min(self.cfg.master_tick, 0.05))
            if self._stopping:
                return
            ready = self.table.count(WorkerState.READY)
            if ready >= self.cfg.workers:
                log.info(
                    "ready: %d worker(s) accepting on %s",
                    ready,
                    self.cfg.address,
                )
                return
            if self._clock() >= deadline:
                self._fatal = (
                    f"only {ready}/{self.cfg.workers} workers became ready within "
                    f"{self.cfg.boot_timeout:.0f}s"
                )
                log.error("%s", self._fatal)
                self._exit_code = int(ExitCode.WORKER_BOOT)
                self._stopping = True
                return

    # ==================================================================
    # main loop
    # ==================================================================
    def _main_loop(self) -> None:
        while not self._stopping:
            self._poll_once(self.cfg.master_tick)
        if self._fatal:
            log.error("fatal: %s", self._fatal)

    def _poll_once(self, timeout: float) -> None:
        assert self._selector is not None
        if not self._selector.get_map():
            # Windows rejects select() with three empty descriptor sets
            # (WinError 10022), and POSIX would happily block for the full
            # timeout. Neither is what we mean by "wait".
            time.sleep(timeout)
        else:
            try:
                events = self._selector.select(timeout)
            except OSError as exc:  # pragma: no cover
                if exc.errno == errno.EINTR:
                    events = []
                else:
                    raise
            for key, mask in events:
                data = key.data
                if isinstance(data, tuple) and self._endpoint is not None:
                    self._endpoint.on_event(key, mask)
                elif data == "wakeup" and self._hub is not None:
                    # Consume the wakeup byte now; the queue is drained inside
                    # the tick where it is safe to run handlers.
                    self._hub.poll()
        self._tick()

    def _tick(self) -> None:
        now = self._clock()
        self._drain_signals(now)
        self._reap_children(now)
        self._read_pipes(now)
        if self._endpoint is not None:
            # Still served while draining: the point of /metrics during a
            # shutdown is watching it happen.
            self._endpoint.tick(now)
        if self._stopping:
            # During shutdown the sequence in ``_shutdown`` owns escalation;
            # running the health policy here would fight it.
            self._flush_channels()
            return
        intents = pol.evaluate_health(self.table, now, self.policy)
        self._execute_intents(intents, now)
        self._flush_channels()
        self._run_timers(now)
        overrun = self._clock() - now
        if overrun > 0.05:
            self._tick_overruns += 1
            log.warning("master tick took %.3fs", overrun)

    # ---- 1. signals ---------------------------------------------------
    def _drain_signals(self, now: float) -> None:
        assert self._hub is not None
        for sig in self._hub.drain():
            if sig == getattr(signal, "SIGCHLD", None):
                continue  # reap_children runs immediately after this
            if sig in (
                signal.SIGTERM,
                signal.SIGINT,
                getattr(signal, "SIGQUIT", None),
                getattr(signal, "SIGBREAK", None),
            ):
                if sig == signal.SIGINT:
                    self._stop_signals += 1
                    if self._stop_signals > 1:
                        log.warning("second interrupt: killing workers immediately")
                        self._force = True
                self._request_stop(f"signal {sig}")
            elif sig == getattr(signal, "SIGHUP", None):
                self._request_reload("SIGHUP")
            elif sig == getattr(signal, "SIGUSR1", None):
                # logrotate's postrotate hook: reopen the files, then dump state
                # so the same signal remains useful for diagnostics.
                self._broadcast_reopen()
                self._dump_state()
            elif sig == getattr(signal, "SIGWINCH", None):
                # SIGWINCH is what a terminal sends when its window changes size.
                # It used to trigger a rolling replacement, which meant that
                # resizing the terminal a server was started in replaced every
                # worker - surprising, and pure capacity loss for no reason. A
                # deliberate "restart the workers" is a rollout request, not a
                # window event; the signal is only recorded now.
                # Throttled: dragging a window edge can produce bursts of these.
                if now - self._last_winch_log >= _WINCH_LOG_INTERVAL:
                    self._last_winch_log = now
                    log.info(
                        "SIGWINCH ignored (terminal resize); "
                        "send SIGHUP to reload the configuration"
                    )
                else:
                    log.debug("SIGWINCH ignored (throttled)")
            elif sig in (
                getattr(signal, "SIGTTIN", None),
                getattr(signal, "SIGTTOU", None),
            ):
                log.info("dynamic worker scaling is not implemented yet")
            else:  # pragma: no cover - platform specific
                log.debug("ignoring signal %s", sig)

    def _request_stop(self, reason: str) -> None:
        if self._stopping:
            return
        log.info("shutting down (%s)", reason)
        self._stopping = True

    def _broadcast_reopen(self) -> None:
        for handle in list(self.table.live()):
            channel = handle.channel
            if channel is None:  # pragma: no cover - mid-teardown
                continue
            try:
                channel.ctl.send_json(Message.REOPEN_LOG, {})
            except ChannelFull:  # pragma: no cover - wedged worker
                log.warning("worker %d missed the reopen request", handle.wid)

    def _dump_state(self) -> None:  # pragma: no cover - diagnostic
        log.warning(
            "state dump: %s restarts=%d failures=%d overlapped_ticks=%d gate=%.2f",
            self.table.describe(),
            self._restart_total,
            self._consecutive_failures,
            self._tick_overruns,
            max(0.0, self._spawn_gate - self._clock()),
        )
        for h in self.table:
            log.warning(
                "  w%d pid=%d state=%s ready=%s silent=%.1fs inflight=%d lag=%dms",
                h.wid,
                h.pid,
                h.state.value,
                "yes" if h.ready_at else "no",
                h.silent_for(self._clock()),
                h.inflight,
                h.loop_lag_ms,
            )

    # ---- 2. reap ------------------------------------------------------
    def _reap_children(self, now: float) -> None:
        assert self._spawner is not None
        for info in self._spawner.reap():
            handle = self.table.by_pid(info.pid)
            if handle is None:
                # Either an already-handled exit (EOF arrived first) or a child
                # forked before it made it into the table. Neither is an error.
                log.debug("reaped untracked pid %d", info.pid)
                continue
            # waitpid can win the race with the next pipe poll. Collect
            # pending snapshots before retirement, without acting on control
            # messages (or handling EOF a second time) for a dead worker.
            if handle.channel is not None:
                frames, _ = self._receive_frames(handle)
                for frame in frames:
                    if frame.kind == Message.METRICS:
                        self._apply_metrics(handle, frame, now)
            self._record_exit(handle, now, info.exit_code, info.signal, "process exit")

    # ---- 3. channels --------------------------------------------------
    @staticmethod
    def _receive_frames(handle: WorkerHandle):
        try:
            return handle.channel.hb.recv()
        except ChannelError as exc:
            log.error("worker %d sent malformed data: %s", handle.wid, exc)
            return [], True

    def _read_pipes(self, now: float) -> None:
        for handle in list(self.table):
            if handle.channel is None:
                continue
            frames, eof = self._receive_frames(handle)
            for frame in frames:
                self._handle_frame(handle, frame, now)
            if eof and not handle.exit_handled:
                self._handle_channel_eof(handle, now)

    def _handle_channel_eof(self, handle: WorkerHandle, now: float) -> None:
        assert self._spawner is not None
        # Usually the process is already gone and waitpid has the real status.
        info = self._spawner.try_wait(handle.pid)
        if info is not None:
            self._record_exit(handle, now, info.exit_code, info.signal, "channel closed")
            return
        log.warning(
            "worker %d (pid=%d) closed its heartbeat channel but is still running",
            handle.wid,
            handle.pid,
        )
        if not self._stopping:
            # A worker without a heartbeat channel can never be trusted again:
            # we cannot see its state, cannot drain it, and cannot prove it is
            # making progress. Reclaim the slot.
            self._spawner.terminate(handle.pid)
        self._record_exit(handle, now, None, None, "channel closed")

    def _handle_frame(self, handle: WorkerHandle, frame, now: float) -> None:
        if frame.kind == Message.HELLO:
            payload = _json(frame)
            proto = payload.get("proto")
            if proto != PROTO_VERSION:
                log.error(
                    "worker %d speaks protocol %r, expected %d; killing it",
                    handle.wid,
                    proto,
                    PROTO_VERSION,
                )
                assert self._spawner is not None
                self._spawner.terminate(handle.pid)
            elif payload.get("wid") not in (None, handle.wid):
                log.error(
                    "worker %d identified itself as %r; killing it",
                    handle.wid,
                    payload.get("wid"),
                )
                assert self._spawner is not None
                self._spawner.terminate(handle.pid)
            return

        if frame.kind == Message.READY:
            was_booting = handle.state is WorkerState.BOOTING
            handle.mark_ready(now)
            self._consecutive_failures = 0
            if was_booting:
                log.info(
                    "worker %d ready (pid=%d, boot=%sms)",
                    handle.wid,
                    handle.pid,
                    _json(frame).get("boot_ms", "?"),
                )
            return

        if frame.kind == Message.HEARTBEAT:
            try:
                hb = decode_heartbeat(frame)
            except ChannelError as exc:
                log.warning("worker %d: %s", handle.wid, exc)
                return
            self._apply_heartbeat(handle, hb, now)
            return

        if frame.kind == Message.BOOT_FAILED:
            payload = _json(frame)
            handle.boot_error = str(payload.get("error", "unknown startup failure"))
            code = payload.get("exit_code") or int(ExitCode.WORKER_BOOT)
            log.error(
                "worker %d failed to boot: %s", handle.wid, handle.boot_error
            )
            if self._replacement_failed(handle, handle.boot_error):
                return
            self._fatal = f"worker {handle.wid} failed to boot: {handle.boot_error}"
            self._exit_code = int(code)
            self._stopping = True
            return

        if frame.kind == Message.CONFIG_ACK:
            payload = _json(frame)
            if payload.get("version") != self._config_version or handle.wid not in self._ack_deadline:
                return  # late or duplicate acknowledgement
            if "error" in payload:
                self._ack_failed(handle.wid, payload["error"])
            else:
                handle.acked_version = self._config_version
                del self._ack_deadline[handle.wid]
                if not self._ack_deadline and not self._sync_failed:
                    self._applied(self._ack_started)
            return

        if frame.kind == Message.METRICS:
            self._apply_metrics(handle, frame, now)
            return

        if frame.kind == Message.DRAIN_ACK:
            payload = _json(frame)
            log.info(
                "worker %d draining (%d in-flight, %d connection(s))",
                handle.wid,
                payload.get("inflight", handle.inflight),
                payload.get("conns", 0),
            )
            return

        log.debug("worker %d: ignoring frame 0x%02x", handle.wid, frame.kind)

    # ---- metrics collection -------------------------------------------
    def _apply_metrics(self, handle: WorkerHandle, frame, now: float) -> None:
        payload = _json(frame)
        raw = payload.get("snapshot")
        if not isinstance(raw, dict):  # pragma: no cover - defensive
            return
        try:
            snapshot = decode_snapshot(raw)
        except (KeyError, TypeError, ValueError) as exc:  # pragma: no cover
            log.warning("worker %d sent a malformed snapshot: %s", handle.wid, exc)
            return
        self.metrics.update(handle.wid, snapshot, now)
        if snapshot.truncated:
            log.warning("worker %d truncated its metrics snapshot", handle.wid)
        token = payload.get("id")
        pending = self._collect_pending.get(token) if token is not None else None
        if pending is not None:
            pending.discard(handle.wid)
        if payload.get("final"):
            # The worker is leaving; fold its totals in now so the next scrape
            # does not report a drop that never happened.
            self.metrics.retire(handle.wid)

    def _begin_collect(self) -> int | None:
        """Ask every live worker for a snapshot. Returns a token, or None."""
        targets = [
            handle
            for handle in self.table
            if handle.channel is not None and handle.state is not WorkerState.EXITED
        ]
        if not targets:
            return None
        token = self.metrics.next_collect_id()
        expected: set[int] = set()
        for handle in targets:
            assert handle.channel is not None
            try:
                handle.channel.ctl.send_json(Message.COLLECT, {"id": token})
            except ChannelFull:
                # A worker that cannot keep up with its control channel is
                # already in trouble; the scrape goes on without it and its
                # snapshot age will say so.
                log.warning("worker %d control channel full; skipping collect", handle.wid)
                continue
            expected.add(handle.wid)
        if not expected:
            return None
        self._collect_pending[token] = expected
        self._collect_deadline[token] = self._clock() + COLLECT_TIMEOUT
        return token

    def _collect_done(self, token: int) -> bool:
        pending = self._collect_pending.get(token)
        if pending is None:
            return True
        if pending and self._clock() < self._collect_deadline.get(token, 0.0):
            return False
        # Either everyone answered or the deadline passed; a late snapshot still
        # lands in the hub and shows up in the next scrape.
        self._collect_pending.pop(token, None)
        self._collect_deadline.pop(token, None)
        return True

    def _render_metrics(self) -> str:
        return self.metrics.render(
            now=self._clock(),
            max_age=self._max_snapshot_age,
            extra=self._master_metrics(),
            expected_workers=(h.wid for h in self.table.live()),
        )

    def _master_metrics(self):
        """The master's own series, which no worker can report."""
        from keel.obs.snapshot import COUNTER, GAUGE, Family, MetricMeta, Snapshot

        states: dict[tuple[str, ...], float] = {}
        for handle in self.table:
            label = (handle.state.value,)
            states[label] = states.get(label, 0.0) + 1.0
        snapshot = Snapshot(
            {
                "keel_workers": Family(
                    MetricMeta(
                        "keel_workers",
                        GAUGE,
                        "Workers by state",
                        ("state",),
                    ),
                    states,
                ),
                "keel_worker_restarts_total": Family(
                    MetricMeta(
                        "keel_worker_restarts_total",
                        COUNTER,
                        "Workers respawned since the master started",
                    ),
                    {(): float(self._restart_total)},
                ),
                "keel_master_uptime_seconds": Family(
                    MetricMeta(
                        "keel_master_uptime_seconds",
                        GAUGE,
                        "Seconds since the master started",
                    ),
                    {(): max(0.0, self._clock() - self._started_at)},
                ),
                "keel_master_tick_overruns_total": Family(
                    MetricMeta(
                        "keel_master_tick_overruns_total",
                        COUNTER,
                        "Ticks that took longer than 50ms",
                    ),
                    {(): float(self._tick_overruns)},
                ),
                "keel_config_version": Family(
                    MetricMeta(
                        "keel_config_version",
                        GAUGE,
                        "Configuration snapshot currently in effect",
                    ),
                    {(): float(self._config_version_gauge)},
                ),
                "keel_config_reloads_total": Family(
                    MetricMeta(
                        "keel_config_reloads_total",
                        COUNTER,
                        "Configuration reloads that completed",
                    ),
                    {(): float(self._reloads_ok)},
                ),
                "keel_config_last_reload_seconds": Family(
                    MetricMeta(
                        "keel_config_last_reload_seconds",
                        GAUGE,
                        "Duration of the last completed reload",
                    ),
                    {(): float(self._last_reload_seconds)},
                ),
                "keel_workers_replaced_total": Family(
                    MetricMeta(
                        "keel_workers_replaced_total",
                        COUNTER,
                        "Workers retired by a rolling replacement",
                    ),
                    {(): float(self._replaced_total)},
                ),
                "keel_reload_throttled_total": Family(
                    MetricMeta(
                        "keel_reload_throttled_total",
                        COUNTER,
                        "Reloads suppressed by the storm guard",
                    ),
                    {(): float(self._reload_failures.get("throttled", 0))},
                ),
                "keel_config_reload_failed_total": Family(
                    MetricMeta(
                        "keel_config_reload_failed_total",
                        COUNTER,
                        "Reloads that did not take effect",
                        ("reason",),
                    ),
                    {
                        (reason,): float(count)
                        for reason, count in self._reload_failures.items()
                    },
                ),
            }
        )
        return snapshot

    # ---- endpoint handlers --------------------------------------------
    def _healthz(self) -> dict:
        return {
            "status": "ok",
            "uptime": round(max(0.0, self._clock() - self._started_at), 3),
            "pid": os.getpid(),
            "workers": len(self.table),
        }

    def _readyz(self) -> tuple[int, dict]:
        ready = self.table.count(WorkerState.READY)
        target = self.cfg.workers
        healthy = ready >= target and not self._stopping
        payload = {
            "status": "ready" if healthy else "not ready",
            "ready": ready,
            "workers": target,
            "detail": [
                {
                    "wid": handle.wid,
                    "pid": handle.pid,
                    "state": handle.state.value,
                    "inflight": handle.inflight,
                }
                for handle in self.table
            ],
        }
        return (200 if healthy else 503), payload

    def _debug_state_dump(self) -> dict:
        return {
            "pid": os.getpid(),
            "config": {"digest": self.cfg.digest, "workers": self.cfg.workers},
            "workers": [
                {
                    "wid": handle.wid,
                    "pid": handle.pid,
                    "state": handle.state.value,
                    "inflight": handle.inflight,
                    "loop_lag_ms": handle.loop_lag_ms,
                    "silent_for": round(handle.silent_for(self._clock()), 3),
                    "restarts": handle.restart_count,
                }
                for handle in self.table
            ],
            "metrics": {
                "live_workers": self.metrics.workers,
                "retired_series": self.metrics.retired_series,
            },
            "restarts": self._restart_total,
            "tick_overruns": self._tick_overruns,
        }

    def _apply_heartbeat(self, handle: WorkerHandle, hb: Heartbeat, now: float) -> None:
        if hb.seq <= handle.hb_seq:
            # Reordering is impossible on a stream socket, so this means either
            # a duplicate after a restart or a corrupted frame. Either way the
            # timestamp must not move backwards.
            handle.out_of_order += 1
            return
        handle.hb_seq = hb.seq
        handle.last_seen = now
        handle.inflight = hb.inflight
        handle.loop_lag_ms = hb.loop_lag_ms
        if handle.probe_sent_at is not None:
            # It answered. Leaving the timestamp in place would make the *next*
            # stall escalate straight to SIGTERM, because the probe grace would
            # already look expired.
            handle.probe_sent_at = None
        if handle.state is WorkerState.BOOTING and hb.state == HeartbeatState.READY:
            handle.mark_ready(now)

    # ---- 4/5. health --------------------------------------------------
    def _execute_intents(self, intents: list[pol.Intent], now: float) -> None:
        assert self._spawner is not None
        # Transitions first: an intent list may contain MARK_UNRESPONSIVE and
        # TERMINATE for the same worker, and the order inside the list is not
        # something callers should have to care about.
        for intent in intents:
            if intent.kind is pol.IntentKind.MARK_UNRESPONSIVE:
                handle = self.table.get(intent.wid) if intent.wid else None
                if handle is not None:
                    handle.mark_unresponsive(now)
                    log.error(
                        "worker %d (pid=%d) unresponsive for %.1fs",
                        handle.wid,
                        handle.pid,
                        handle.silent_for(now),
                    )

        for intent in intents:
            handle = self.table.get(intent.wid) if intent.wid is not None else None
            if intent.kind is pol.IntentKind.WARN:
                if now - self._last_mass_warning > 5.0:
                    log.warning("%s", intent.reason)
                    self._last_mass_warning = now
                continue
            if handle is None or handle.state is WorkerState.EXITED:
                continue
            if intent.kind is pol.IntentKind.PROBE:
                handle.probe_sent_at = now
                if not self._spawner.probe(handle.pid):
                    # No SIGUSR1 on this platform: skip straight to escalation
                    # by pretending the grace period already elapsed.
                    handle.probe_sent_at = now - self.policy.probe_grace - 0.001
                log.warning(
                    "worker %d (pid=%d) missed heartbeats for %.1fs, probing",
                    handle.wid,
                    handle.pid,
                    handle.silent_for(now),
                )
            elif intent.kind is pol.IntentKind.TERMINATE:
                log.error(
                    "worker %d (pid=%d) did not answer the probe, draining it",
                    handle.wid,
                    handle.pid,
                )
                self._send_drain(handle, intent.reason)
                handle.begin_drain(now)
            elif intent.kind is pol.IntentKind.KILL:
                log.error(
                    "killing worker %d (pid=%d): %s", handle.wid, handle.pid, intent.reason
                )
                self._spawner.terminate(handle.pid)
                if handle.state is not WorkerState.DRAINING:
                    handle.begin_drain(now)

    def _send_shutdown_now(self, handle: WorkerHandle) -> None:
        """Tell a worker to abandon in-flight work immediately.

        Best effort on purpose: an unqueueable frame means the channel is
        already unusable, and the SIGKILL fallback in ``_shutdown`` covers it.
        """
        channel = handle.channel
        if channel is None:
            return
        try:
            channel.ctl.send_json(Message.SHUTDOWN_NOW, {"reason": "forced"})
        except ChannelFull:
            log.debug("cannot queue SHUTDOWN_NOW for worker %d", handle.wid)

    def _send_drain(
        self, handle: WorkerHandle, reason: str, deadline_ms: int | None = None
    ) -> None:
        """Ask a worker to stop accepting and finish in-flight work.

        The deadline must match the budget the *master* will actually wait.
        Sending ``drain_grace`` during a shutdown whose budget is
        ``graceful_timeout`` makes the worker abandon in-flight requests early -
        a silent capacity loss that looks like a stuck client to the operator.
        """
        assert self._spawner is not None
        channel = handle.channel
        if channel is None:
            self._spawner.interrupt(handle.pid)
            return
        if deadline_ms is None:
            deadline_ms = int(self.cfg.drain_grace * 1000)
        try:
            queued = channel.ctl.send_json(
                Message.DRAIN, {"deadline_ms": deadline_ms, "reason": reason}
            )
        except ChannelFull:
            queued = False
        if queued:
            log.debug("drain frame queued for worker %d", handle.wid)
            return
        # Never assume the frame arrived: an undelivered DRAIN would cost the
        # worker its whole drain budget before the SIGTERM escalation.
        log.warning(
            "worker %d control channel unavailable (backlog=%d), using SIGTERM",
            handle.wid,
            channel.ctl.backlog,
        )
        self._spawner.interrupt(handle.pid)

    def _flush_channels(self) -> None:
        """Retry partially written frames.

        ``Peer.send`` flushes what it can, but a frame that hit a full socket
        buffer would otherwise sit in the queue until the next send on that
        channel - which may be the DRAIN frame that is never sent again.
        """
        for handle in self.table:
            channel = handle.channel
            if channel is None:
                continue
            channel.ctl.flush()
            channel.hb.flush()

    # ---- 6. timers ----------------------------------------------------
    def _run_timers(self, now: float) -> None:
        if self._stopping:
            return
        for wid, deadline in list(self._ack_deadline.items()):
            if now >= deadline:
                self._ack_failed(wid, "timed out")
        if self._pending_reload and not self._ack_deadline and not self._rollout:
            reason, force, tls = self._pending_reload
            self._pending_reload = None
            self._request_reload(reason, force_rollout=force, reload_tls=tls)
        if self._watcher is not None and self._watcher.poll(now):
            # A config edit is settled by diffing two snapshots; a code edit is
            # invisible to that diff, so it needs new processes or it is a no-op.
            self._request_reload(
                "file change", force_rollout=self._watcher.code_changed,
                reload_tls=self._watcher.certificates_changed,
            )
        if self._rollout is not None:
            self._drive_rollout(now)
        if now < self._spawn_gate:
            return
        self._spawn_gate = 0.0
        if self._rollout is not None:
            # The rollout owns spawning while it runs; filling capacity here
            # would race it for the surge budget.
            return
        self._fill_capacity(now)

    # ==================================================================
    # reload
    # ==================================================================
    def _request_reload(
        self, reason: str, *, force_rollout: bool = False, reload_tls: bool = False
    ) -> None:
        if self._stopping:
            return
        reload_tls |= reason == "SIGHUP" and bool(self.cfg.tls_certfile)
        if self._ack_deadline or self._rollout:
            # Coalesce saves made while the previous version is in flight.
            if self._pending_reload:
                _, force, tls = self._pending_reload
                force_rollout |= force
                reload_tls |= tls
            self._pending_reload = (reason, force_rollout, reload_tls)
            return
        self._reload(reason, force_rollout=force_rollout, reload_tls=reload_tls)

    def _throttled(self, now: float) -> bool:
        if now < self._cooldown_until:
            return True
        window = self.cfg.reload_throttle_window
        self._reload_times = [t for t in self._reload_times if now - t <= window]
        if len(self._reload_times) >= self.cfg.reload_throttle_max:
            self._cooldown_until = now + self.cfg.reload_cooldown
            return True
        return False

    def _reload(
        self, reason: str, *, force_rollout: bool = False, reload_tls: bool = False
    ) -> None:
        started = self._clock()
        fresh = self.cfg if reload_tls and self.cfg.config_path is None else self._load_candidate()
        if fresh is None:
            return

        changes = diff(self.cfg, fresh)
        if bool(fresh.apps) != bool(self.cfg.apps):
            self._count_failure("immutable")
            log.error("switching between a positional app and [[apps]] requires a restart")
            return
        reload_tls = (reload_tls or self._sync_failed) and bool(fresh.tls_certfile)
        if changes.is_empty and not (
            force_rollout or reload_tls or self._sync_failed or self._partial_rollout
        ):
            log.info("reload (%s): configuration is unchanged", reason)
            return
        if changes.is_empty and force_rollout and self._preloaded is not None:
            # With --preload the master imported the application once and the
            # workers inherited it: replacing them inherits the *old* modules, so
            # the code change would be rolled out unchanged. Say so instead of
            # reporting a successful rollout that changed nothing.
            log.warning(
                "reload (%s): app was preloaded, so replacing workers cannot pick "
                "up a code change; restart the master (reload_mode = restart is "
                "not implemented)",
                reason,
            )
            return
        if changes.is_empty and force_rollout:
            log.info(
                "reload (%s): no configuration change; replacing workers "
                "(watched code changed)",
                reason,
            )
        if changes.blocked:
            self._count_failure("immutable")
            log.error(
                "reload (%s) rejected: %s. Change it and restart the master.",
                reason,
                changes.why_blocked(),
            )
            return
        if fresh.reload_mode == "restart":
            log.warning(
                "reload_mode=restart is not implemented; treating this reload "
                "as strict (workers are replaced, the master is not)"
            )

        if self._throttled(started):
            self._count_failure("throttled")
            log.warning("reload (%s) throttled for %.1fs", reason, self.cfg.reload_cooldown)
            return
        log.info("reloading configuration (%s): %s", reason, changes.describe())

        previous = self.cfg
        if not self._apply_master(fresh, changes):
            return
        self._reload_times.append(started)

        # A replacement receives the entire snapshot at boot. Never send
        # structural changes to workers that are still serving the old app.
        self._config_version += 1
        retry = self._sync_failed
        self._sync_failed = False
        if changes.needs_rollout or force_rollout or self._partial_rollout:
            self._rollout_previous = previous
            self._start_rollout(fresh, started)
            return
        if changes.hot_w or reload_tls or retry:
            self._ack_started = started
            self._broadcast_config(fresh, reload_tls=reload_tls)
        if not self._ack_deadline and not self._sync_failed:
            self._applied(started)

    def _apply_master(self, fresh, changes) -> bool:
        # Validate a new monitoring bind before committing other settings.
        if changes.hot_m.keys() & {"metrics_enabled", "metrics_bind", "enable_debug_endpoints"}:
            try:
                self._configure_endpoint(fresh)
            except (OSError, ValueError, OverflowError) as exc:
                self._count_failure("metrics_bind")
                log.error("reload rejected, keeping previous monitoring endpoint: %s", exc)
                return False
        self.cfg = fresh
        self._max_snapshot_age = max(5.0, 3 * fresh.heartbeat_interval)
        if (changes.hot_m.keys() & {"reload_interval", "reload_dirs", "reload_debounce"}
                or changes.hot_w.keys() & {"tls_certfile", "tls_keyfile"}
                or changes.roll.keys() & {"tls_sni", "tls_certfile", "tls_keyfile"}):
            self._start_watcher()
        self.policy = pol.HealthPolicy.from_config(fresh)
        self.flaps = pol.FlapDetector(
            window=fresh.flap_window, threshold=fresh.flap_threshold
        )
        if changes.hot_m.get("backlog"):
            try:
                for listener in self._listeners:
                    listener.listen(fresh.backlog)
            except OSError as exc:  # pragma: no cover - unusual
                log.warning("cannot apply new backlog: %s", exc)
        return True

    def _applied(self, started: float) -> None:
        self._config_version_gauge = self._config_version
        self._reloads_ok += 1
        self._last_reload_seconds = self._clock() - started
        log.info("configuration applied (v%d, %.0fms)", self._config_version,
                 self._last_reload_seconds * 1000)

    def _ack_failed(self, wid: int, reason: str) -> None:
        self._ack_deadline.pop(wid, None)
        if not self._sync_failed:
            self._count_failure("ack")
        self._sync_failed = True
        log.warning("worker %d did not apply v%d: %s", wid, self._config_version, reason)

    def _load_candidate(self):
        """Build a fresh snapshot from disk. Any failure keeps the old one."""
        path = self.cfg.config_path
        if path is None:
            # Everything came from the CLI, so there is nothing to re-read.
            log.info("reload ignored: no configuration file")
            return None
        try:
            fresh = build_config(path, **dict(self.cfg.overrides))
        except KeelError as exc:
            self._count_failure("parse")
            log.error("reload failed, keeping v%d: %s", self._config_version, exc)
            return None
        except OSError as exc:  # pragma: no cover - unreadable file
            self._count_failure("parse")
            log.error("reload failed, keeping v%d: %s", self._config_version, exc)
            return None
        return fresh

    def _broadcast_config(self, fresh, *, reload_tls: bool = False) -> None:
        payload = {"version": self._config_version, "config": fresh.to_dict(),
                   "reload_tls": reload_tls}
        for handle in list(self.table.live()):
            channel = handle.channel
            try:
                queued = channel is not None and channel.ctl.send_json(Message.CONFIG, payload)
            except ChannelError:
                queued = False
            if queued:
                self._ack_deadline[handle.wid] = self._clock() + _CONFIG_ACK_TIMEOUT
            else:
                self._ack_failed(handle.wid, "control channel unavailable")

    def _start_rollout(self, fresh, started: float) -> None:
        target = max(1, int(fresh.workers))
        min_healthy = max(1, math.ceil(target * fresh.min_healthy_ratio))
        surge = max(1, math.ceil(target * 0.25))
        max_draining = max(1, target // 4)
        self._rollout = Rollout(
            target=target,
            version=self._config_version,
            min_healthy=min(target, min_healthy),
            surge=surge,
            max_draining=max_draining,
            started_at=started,
        )
        log.info(
            "rolling replacement started (v%d, target=%d, min_healthy=%d, surge=%d)",
            self._config_version,
            target,
            min(target, min_healthy),
            surge,
        )

    def _drive_rollout(self, now: float) -> None:
        rollout = self._rollout
        if rollout is None or self._spawner is None:
            return
        action, handle = rollout.step(
            live=list(self.table.live()),
            now=now,
            boot_timeout=self.cfg.boot_timeout,
            stall_timeout=self.cfg.boot_timeout + self.cfg.drain_grace + _TERM_GRACE,
        )
        if action is Step.SPAWN:
            if now < self._spawn_gate:
                return
            self._spawn_one(now)
            rollout.spawned += 1
        elif action is Step.DRAIN:
            # A planned exit: the rollout owns this slot and is already spawning
            # its replacement. Without the flag the arbiter would count it as an
            # unexpected exit, which inflates the restart counters and - for a
            # rollout of five or more workers - trips the flap detector hard
            # enough to declare the pool "crash-looping" and give up.
            handle.expected_exit = True
            self._send_drain(handle, "reload", deadline_ms=int(self.cfg.drain_grace * 1000))
            handle.begin_drain(now)
            rollout.drained += 1
            self._replaced_total += 1
            log.debug(
                "rollout: draining worker %d (v%d) to make room for v%d",
                handle.wid,
                handle.config_version,
                rollout.version,
            )
        elif action is Step.FAILED:
            self._abort_rollout(rollout.abort_reason)
        elif action is Step.FINISHED:
            elapsed = now - rollout.started_at
            self._config_version_gauge = rollout.version
            self._reloads_ok += 1
            self._last_reload_seconds = elapsed
            log.info(
                "configuration reloaded (v%d, %d worker(s) in %.2fs)",
                rollout.version,
                rollout.target,
                elapsed,
            )
            self._rollout = None
            self._rollout_previous = None
            self._partial_rollout = False

    def _replacement_failed(self, handle: WorkerHandle, reason: str) -> bool:
        """A failed probe must not shut down a healthy serving pool."""
        if (self._rollout is None or not self._rollout.is_new(handle)
                or handle.ready_at is not None or handle.expected_exit):
            return False
        handle.expected_exit = True
        self._abort_rollout(f"worker {handle.wid} failed before READY: {reason}")
        return True

    def _abort_rollout(self, reason: str) -> None:
        self._count_failure("roll")
        log.error("rolling replacement aborted: %s", reason)
        previous = self._rollout_previous
        # If part of the pool already changed, only another full replacement
        # can establish a single version. A HOT-W ACK would be insufficient.
        self._partial_rollout |= any(
            self._rollout.is_new(h) and not h.expected_exit for h in self.table.live()
        )
        self._rollout = None
        self._rollout_previous = None
        if previous is not None:
            # Keep serving workers alive. Spawn any missing capacity from
            # the previous snapshot, and allow the next edit to retry.
            if not self._apply_master(previous, diff(self.cfg, previous)):
                log.error("cannot restore previous master configuration")

    def _count_failure(self, reason: str) -> None:
        self._reload_failures[reason] = self._reload_failures.get(reason, 0) + 1

    # ---- spawning -----------------------------------------------------
    def _fill_capacity(self, now: float | None = None) -> None:
        assert self._spawner is not None
        now = self._clock() if now is None else now
        missing = self.cfg.workers - len(self.table.live())
        for _ in range(max(0, missing)):
            if self._stopping:
                return
            self._spawn_one(now)

    def _spawn_one(self, now: float) -> None:
        assert self._spawner is not None
        wid, generation = self.table.next_identity()
        spec = WorkerSpec(
            wid=wid,
            generation=generation,
            config=self.cfg.to_dict(),
            config_path=str(self.cfg.config_path) if self.cfg.config_path else None,
            app=self._app_ref,
            master_pid=os.getpid(),
        )
        # A fork must not keep the old monitoring port or a scrape alive
        # after the master disables or moves the endpoint.
        fds = self._endpoint.fds if self._endpoint is not None else ()
        for fd in fds:
            self._spawner.register_close_fd(fd)
        try:
            result: SpawnResult = self._spawner.spawn(spec, self._preloaded)
        except OSError as exc:
            log.error("cannot spawn worker %d: %s", wid, exc)
            self._consecutive_failures += 1
            self._spawn_gate = now + pol.backoff_delay(
                self._consecutive_failures,
                base=self.cfg.restart_base,
                cap=self.cfg.restart_cap,
                rand=self._rand,
            )
            return
        finally:
            for fd in fds:
                self._spawner.forget_close_fd(fd)
        handle = WorkerHandle(
            wid=wid,
            pid=result.pid,
            generation=generation,
            spawned_at=now,
            restart_count=self._consecutive_failures,
        )
        handle.channel = result
        handle.config_version = self._config_version
        self.table.add(handle)
        log.info("spawned worker %d (pid=%d)", wid, result.pid)
        log.debug(
            "w%d ctl local=%r peer=%r | hb local=%r peer=%r",
            wid,
            result.ctl.sock.getsockname(),
            result.ctl.sock.getpeername(),
            result.hb.sock.getsockname(),
            result.hb.sock.getpeername(),
        )

    # ---- exit bookkeeping ---------------------------------------------
    def _record_exit(
        self,
        handle: WorkerHandle,
        now: float,
        code: int | None,
        sig: int | None,
        reason: str,
    ) -> None:
        if handle.exit_handled:
            return
        handle.exit_handled = True
        if handle.wid in self._ack_deadline:
            self._ack_failed(handle.wid, "worker exited")
        handle.mark_exited(now, code, sig)
        self._close_channel(handle)
        self.table.remove(handle.wid)
        # Fold the worker's last totals into `retired` before anything else can
        # scrape: the exported counter must not dip just because a process died.
        self.metrics.retire(handle.wid)
        for pending in self._collect_pending.values():
            pending.discard(handle.wid)

        action = pol.classify_exit(handle, stopping=self._stopping)
        if self._stopping:
            log.info(
                "worker %d (pid=%d) exited: %s", handle.wid, handle.pid, handle.describe_exit()
            )
            return
        if self._replacement_failed(handle, handle.describe_exit()):
            return
        if action is pol.RestartAction.FATAL:
            log.error(
                "worker %d (pid=%d) cannot start (%s); refusing to restart",
                handle.wid,
                handle.pid,
                handle.describe_exit(),
            )
            self._fatal = (
                f"application failed to start (worker exit {handle.describe_exit()})"
            )
            self._exit_code = int(code) if code is not None else int(ExitCode.WORKER_BOOT)
            self._stopping = True
            return
        if action is pol.RestartAction.NONE:
            return

        self._restart_total += 1
        self._consecutive_failures += 1
        self.flaps.record(now)
        planned = code in pol.PLANNED_EXITS
        delay = 0.0
        if not planned:
            delay = pol.backoff_delay(
                self._consecutive_failures,
                base=self.cfg.restart_base,
                cap=self.cfg.restart_cap,
                rand=self._rand,
            )
        if self.flaps.is_flapping(now):
            delay = max(delay, min(self.cfg.restart_cap * 2, 60.0))
            log.warning(
                "worker restarts are flapping (%d in %.0fs); slowing respawns",
                self.flaps.count(now),
                self.cfg.flap_window,
            )
        self._spawn_gate = max(self._spawn_gate, now + delay)
        log.warning(
            "worker %d (pid=%d) exited (%s); respawning in %.2fs",
            handle.wid,
            handle.pid,
            handle.describe_exit(),
            delay,
        )
        if self.flaps.should_abort_pool(now, self.cfg.workers):
            log.error(
                "every worker slot restarted %d+ times in %.0fs; giving up",
                self.cfg.flap_threshold,
                self.cfg.flap_window,
            )
            self._fatal = "workers are crash-looping"
            self._exit_code = int(ExitCode.FATAL)
            self._stopping = True

    def _close_channel(self, handle: WorkerHandle) -> None:
        channel = handle.channel
        if channel is None:
            return
        handle.channel = None
        if self._spawner is not None:
            # Drop these descriptor numbers from the fork close-list *before*
            # closing them, so a subsequent worker cannot inherit a stale
            # number and have its own channel closed in the child.
            for peer in (channel.ctl, channel.hb):
                try:
                    self._spawner.forget_close_fd(peer.sock.fileno())
                except (OSError, ValueError):  # pragma: no cover
                    pass
        try:
            channel.close()
        except Exception:  # pragma: no cover - best effort
            pass

    # ==================================================================
    # shutdown
    # ==================================================================
    def _shutdown(self) -> int:
        self._stopping = True
        self._draining = True
        start = self._clock()
        live = self.table.live()

        if live:
            log.info("draining %d worker(s)", len(live))
        for handle in live:
            self._send_drain(
                handle, "shutdown", deadline_ms=int(self.cfg.graceful_timeout * 1000)
            )
            handle.begin_drain(self._clock())

        if not self._force:
            deadline = start + self.cfg.graceful_timeout
            while not self._force and self.table.live() and self._clock() < deadline:
                self._poll_once(0.05)

            remaining = self.table.live()
            if remaining and not self._force:
                log.warning(
                    "%d worker(s) still draining after %.1fs; sending SIGTERM%s",
                    len(remaining),
                    self.cfg.graceful_timeout,
                    "".join(
                        f" [w{h.wid} backlog={h.channel.ctl.backlog if h.channel else -1}]"
                        for h in remaining
                    ),
                )
                for handle in remaining:
                    assert self._spawner is not None
                    self._spawner.interrupt(handle.pid)
                term_deadline = self._clock() + _TERM_GRACE
                while not self._force and self.table.live() and self._clock() < term_deadline:
                    self._poll_once(0.05)
        if self._force:
            log.warning("forced shutdown: abandoning in-flight work")
            # Tell the workers *why* before killing them: a SHUTDOWN_NOW makes
            # each one close its listener and abort its connections, which the
            # clients see as a closed connection instead of the silence a
            # SIGKILL leaves behind. The window is deliberately tiny - this is
            # the second interrupt, so the operator has already waited.
            for handle in self.table.live():
                self._send_shutdown_now(handle)
            self._flush_channels()
            # Bounded by iteration count rather than by the clock: the clock is
            # injectable, and a fake one never advances, so a deadline computed
            # from it would never expire.
            for _ in range(_FORCE_POLLS):
                if not self.table.live():
                    break
                self._poll_once(_FORCE_GRACE / _FORCE_POLLS)

        remaining = self.table.live()
        if remaining:
            log.error("killing %d unresponsive worker(s)", len(remaining))
            for handle in remaining:
                assert self._spawner is not None
                self._spawner.terminate(handle.pid)
            kill_deadline = self._clock() + _KILL_GRACE
            while self.table.live() and self._clock() < kill_deadline:
                self._poll_once(0.05)

        # A worker that survived SIGKILL means the kernel is out of resources;
        # nothing else can be done, but the channel must not be closed twice.
        for handle in self.table.live():
            log.error("worker %d (pid=%d) survived SIGKILL", handle.wid, handle.pid)
            self._close_channel(handle)
            self.table.remove(handle.wid)

        self._cleanup()
        log.info("master stopped after %.2fs", self._clock() - start)
        self.exit_code = self._exit_code
        return self._exit_code

    def _cleanup(self) -> None:
        if self._endpoint is not None:
            self._endpoint.close()
            self._endpoint = None
        if self._selector is not None:
            try:
                self._selector.close()
            except Exception:  # pragma: no cover
                pass
            self._selector = None
        if self._hub is not None:
            self._hub.close()
            self._hub = None
        if self._spawner is not None:
            try:
                self._spawner.close()
            except Exception:  # pragma: no cover
                pass
        for listener in self._listeners:
            close_listener(listener, self.cfg)
        self._listeners = ()


class _HubProvider(MetricsProvider):
    """Glue between the endpoint's HTTP state machine and the metric hub."""

    __slots__ = ("_arbiter",)

    def __init__(self, arbiter: "Arbiter") -> None:
        self._arbiter = arbiter

    def collect(self) -> int | None:
        return self._arbiter._begin_collect()

    def collected(self, token: int) -> bool:
        return self._arbiter._collect_done(token)

    def render(self) -> str:
        return self._arbiter._render_metrics()


def _json(frame) -> dict:
    try:
        return frame.json()
    except Exception:
        return {}


__all__ = ["Arbiter"]
