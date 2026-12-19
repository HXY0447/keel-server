"""Arbiter behaviour driven by a fake spawner and a fake clock.

No processes, no real time: every supervision decision is a pure function of
"what the workers did" plus "what time it is", which is exactly the property
that makes a supervisor reviewable.
"""

from __future__ import annotations

import os
import pathlib
import selectors
import socket
import tempfile
import time
import unittest

from keel.config.snapshot import Config
from keel.errors import ExitCode
from keel.supervisor.control import (
    FrameDecoder,
    Heartbeat,
    Message,
    Peer,
    encode_heartbeat,
    heartbeat_payload,
)
from keel.supervisor.spawn import ExitInfo, SpawnResult, Spawner
from keel.supervisor.worker_table import WorkerState
from keel.supervisor.arbiter import Arbiter
from keel.watch.watcher import ConfigWatcher


class FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.t = start

    def __call__(self) -> float:
        return self.t

    def advance(self, delta: float) -> None:
        self.t += delta


class FakeHub:
    def __init__(self) -> None:
        self.queue: list[int] = []
        self.fds: tuple[int, int] = ()

    def drain(self) -> list[int]:
        out, self.queue = self.queue, []
        return out

    def poll(self) -> None:
        pass

    def close(self) -> None:
        pass


class FakeWorker:
    def __init__(self, pid: int, wid: int, ctl_m, hb_m, ctl_c, hb_c) -> None:
        self.pid = pid
        self.wid = wid
        self.ctl_master = Peer(ctl_m, name=f"w{wid}.ctl.m")
        self.hb_master = Peer(hb_m, name=f"w{wid}.hb.m")
        self.ctl_child = Peer(ctl_c, name=f"w{wid}.ctl.c")
        self.hb_child = Peer(hb_c, name=f"w{wid}.hb.c")
        self.decoder = FrameDecoder()
        self.drained = False
        self.seen: list = []

    # -- simulated worker behaviour -------------------------------------
    def send_ready(self, boot_ms: int = 5) -> None:
        self.hb_child.send_json(Message.READY, {"wid": self.wid, "pid": self.pid, "boot_ms": boot_ms})

    def send_heartbeat(self, seq: int, state: int = 1, lag: int = 0) -> None:
        self.hb_child.send(
            Message.HEARTBEAT,
            heartbeat_payload(Heartbeat(seq, state, 0, 0, lag, 0)),
        )

    def send_boot_failed(self, code: int = 3) -> None:
        self.hb_child.send_json(
            Message.BOOT_FAILED, {"wid": self.wid, "error": "boom", "exit_code": code}
        )

    def poll(self) -> list:
        frames, _ = self.ctl_child.recv()
        self.seen.extend(frames)
        return frames

    def receive(self) -> list:
        """Every control frame received so far (drains and caches)."""
        self.poll()
        return self.seen

    def close_channels(self) -> None:
        self.ctl_master.close()
        self.hb_master.close()
        self.ctl_child.close()
        self.hb_child.close()


class FakeSpawner(Spawner):
    """Records every command and lets tests script worker outcomes."""

    supports_preload = True

    def __init__(self, config=None) -> None:
        super().__init__(None, config)
        self.config = config
        self.workers: dict[int, FakeWorker] = {}
        self.by_wid: dict[int, FakeWorker] = {}
        self.pending: list[ExitInfo] = []
        self.killed: list[int] = []
        self.interrupted: list[int] = []
        self.probed: list[int] = []
        self.auto_drain = False
        self._next_pid = 4000
        self.spawn_count = 0

    # -- Spawner API -----------------------------------------------------
    def spawn(self, spec, app_obj=None) -> SpawnResult:
        ctl_m, ctl_c = socket.socketpair()
        hb_m, hb_c = socket.socketpair()
        for sock in (ctl_m, ctl_c, hb_m, hb_c):
            sock.setblocking(False)
        self._next_pid += 1
        worker = FakeWorker(self._next_pid, spec.wid, ctl_m, hb_m, ctl_c, hb_c)
        self.workers[worker.pid] = worker
        self.by_wid[spec.wid] = worker
        self.spawn_count += 1
        return SpawnResult(worker.pid, worker.ctl_master, worker.hb_master)

    def reap(self) -> list[ExitInfo]:
        self._collect_drains()
        out, self.pending = self.pending, []
        return out

    def try_wait(self, pid: int) -> ExitInfo | None:
        for i, info in enumerate(self.pending):
            if info.pid == pid:
                return self.pending.pop(i)
        return None

    def terminate(self, pid: int) -> None:
        self.killed.append(pid)
        self._queue_exit(pid, None, 9)

    def interrupt(self, pid: int) -> None:
        self.interrupted.append(pid)
        self._queue_exit(pid, None, 15)

    def probe(self, pid: int) -> bool:
        self.probed.append(pid)
        return True

    def close(self) -> None:
        for worker in self.workers.values():
            worker.close_channels()
        self.workers.clear()

    # -- test helpers ----------------------------------------------------
    def _queue_exit(self, pid: int, code: int | None, sig: int | None) -> None:
        self.pending.append(ExitInfo(pid, code, sig))

    def _collect_drains(self) -> None:
        if not self.auto_drain:
            return
        for pid, worker in list(self.workers.items()):
            if worker.drained:
                continue
            worker.poll()
            if any(f.kind == Message.DRAIN for f in worker.seen):
                worker.drained = True
                self._queue_exit(pid, 0, None)

    def worker(self, wid: int) -> FakeWorker:
        return self.by_wid[wid]

    def crash(self, wid: int, code: int | None = 1, sig: int | None = None) -> None:
        """Simulate a worker dying: channels close and waitpid has a status."""
        worker = self.by_wid[wid]
        worker.hb_child.close()
        worker.ctl_child.close()
        self._queue_exit(worker.pid, code, sig)


def make_config(**overrides) -> Config:
    base = dict(
        workers=2,
        port=0,
        lifespan=False,
        heartbeat_interval=0.1,
        heartbeat_timeout=1.0,
        boot_timeout=5.0,
        probe_grace=0.2,
        drain_grace=1.0,
        graceful_timeout=1.0,
        restart_base=0.5,
        restart_cap=4.0,
        master_tick=0.01,
        access_log=False,
    )
    base.update(overrides)
    cfg = Config(**base)
    cfg.validate()
    return cfg


def make_arbiter(config: Config, spawner: FakeSpawner = None, clock: FakeClock = None):
    spawner = spawner or FakeSpawner(config)
    clock = clock or FakeClock()
    arb = Arbiter(config, "tests.fake:app", spawner=spawner, clock=clock, rand=lambda: 0.5)
    arb._hub = FakeHub()
    arb._selector = selectors.DefaultSelector()
    return arb, spawner, clock


class ReloadAcknowledgementTests(unittest.TestCase):
    def setUp(self):
        arb, self.spawner, self.clock = make_arbiter(make_config(workers=1))
        self.arb = arb
        self.addCleanup(arb._cleanup)
        arb._fill_capacity()
        self.worker = self.spawner.worker(1)
        self.worker.send_ready()
        arb._tick()
        arb._load_candidate = lambda: arb.cfg.merge(drain_idle_grace=2.0)

    def test_waits_for_a_matching_ack_before_reporting_success(self):
        arb = self.arb
        arb._request_reload("test")
        self.assertEqual(arb._reloads_ok, 0)
        self.worker.hb_child.send_json(Message.CONFIG_ACK, {"version": 1})
        arb._tick()
        self.assertEqual(arb._config_version_gauge, 1)
        self.worker.hb_child.send_json(Message.CONFIG_ACK, {"version": 2})
        arb._tick()
        self.assertEqual(arb._config_version_gauge, 2)
        self.assertEqual(arb._reloads_ok, 1)

    def test_timeout_is_counted_once_and_unchanged_candidate_can_retry(self):
        arb = self.arb
        arb._request_reload("test")
        self.clock.advance(3)
        arb._tick()
        arb._tick()
        self.assertFalse(arb._ack_deadline)
        self.assertEqual(arb._reload_failures["ack"], 1)
        self.assertEqual(arb._reloads_ok, 0)
        arb._request_reload("retry")
        self.assertIn(1, arb._ack_deadline)
        self.worker.hb_child.send_json(Message.CONFIG_ACK, {"version": 3, "error": "rejected"})
        arb._tick()
        self.assertEqual(arb._reload_failures["ack"], 2)
        self.assertEqual(arb._config_version_gauge, 1)

    def test_exiting_worker_leaves_no_ack_deadline(self):
        self.arb._request_reload("test")
        self.spawner.crash(1)
        self.arb._tick()
        self.assertFalse(self.arb._ack_deadline)
        self.assertEqual(self.arb._reloads_ok, 0)

    def test_noop_does_not_throttle_and_heartbeat_updates_the_age_limit(self):
        arb = self.arb
        arb._load_candidate = lambda: arb.cfg
        for _ in range(6):
            arb._request_reload("test")
        self.assertEqual(arb._reload_times, [])
        arb._load_candidate = lambda: arb.cfg.merge(heartbeat_interval=4, heartbeat_timeout=15)
        arb._request_reload("test")
        self.assertEqual(arb._max_snapshot_age, 12)
        self.assertIn(1, arb._ack_deadline)

    def test_reaped_worker_contributes_its_final_snapshot_once(self):
        def report(total, final=False):
            snapshot = {"f": [{"n": "requests_total", "k": "counter", "s": [[total]]}]}
            self.worker.hb_child.send_json(Message.METRICS, {"snapshot": snapshot, "final": final})

        report(5)
        self.arb._tick()
        report(10, final=True)
        self.spawner.crash(1, code=0)
        self.arb._tick()
        self.arb._tick()
        merged = self.arb.metrics.merged()
        self.assertEqual(merged.families["requests_total"].samples[()], 10)
        self.assertNotIn(1, self.arb.metrics.ages(self.clock.t))

    def test_replacement_exit_before_ready_aborts_before_any_drain(self):
        arb = self.arb
        previous = arb.cfg
        arb._load_candidate = lambda: previous.merge(threads=20)
        arb._request_reload("test")
        arb._tick()
        self.spawner.crash(2, code=int(ExitCode.CONFIG))
        arb._tick()
        self.assertFalse(arb._stopping)
        self.assertIsNone(arb._rollout)
        self.assertEqual(arb.cfg, previous)
        self.assertEqual(arb.table.get(1).state, WorkerState.READY)
        self.assertEqual(arb._reload_failures, {"roll": 1})

    def test_broken_replacement_does_not_stop_the_serving_worker(self):
        arb = self.arb
        previous = arb.cfg
        arb._load_candidate = lambda: previous.merge(threads=20)
        arb._request_reload("test")
        arb._tick()
        probe = self.spawner.worker(2)
        probe.send_boot_failed(code=int(ExitCode.CONFIG))
        arb._tick()
        self.spawner.crash(2, code=int(ExitCode.CONFIG))
        arb._tick()
        self.assertFalse(arb._stopping)
        self.assertEqual(arb.cfg, previous)
        self.assertEqual(arb.table.get(1).state, WorkerState.READY)
        self.assertEqual(arb._reload_failures, {"roll": 1})
        self.assertIsNone(arb._rollout)
        self.assertEqual(arb._config_version_gauge, 1)

    def test_config_exit_before_ready_is_fatal(self):
        arb, spawner, _ = make_arbiter(make_config(workers=1))
        self.addCleanup(arb._cleanup)
        arb._fill_capacity()
        spawner.crash(1, code=int(ExitCode.CONFIG))
        arb._tick()
        self.assertTrue(arb._stopping)
        self.assertEqual(arb._exit_code, ExitCode.CONFIG)


class CapacityTests(unittest.TestCase):
    def test_fills_to_configured_worker_count(self):
        arb, spawner, _ = make_arbiter(make_config(workers=3))
        try:
            arb._fill_capacity()
            self.assertEqual(spawner.spawn_count, 3)
            self.assertEqual(len(arb.table.live()), 3)
            arb._fill_capacity()
            self.assertEqual(spawner.spawn_count, 3, "must not over-spawn")
        finally:
            arb._cleanup()

    def test_ready_frame_marks_worker_ready(self):
        arb, spawner, clock = make_arbiter(make_config(workers=1))
        try:
            arb._fill_capacity()
            spawner.worker(1).send_ready(boot_ms=42)
            arb._tick()
            self.assertIs(arb.table.get(1).state, WorkerState.READY)
        finally:
            arb._cleanup()

    def test_heartbeat_updates_last_seen(self):
        arb, spawner, clock = make_arbiter(make_config(workers=1))
        try:
            arb._fill_capacity()
            spawner.worker(1).send_ready()
            arb._tick()
            clock.advance(0.3)
            spawner.worker(1).send_heartbeat(seq=0)
            arb._tick()
            self.assertEqual(arb.table.get(1).last_seen, clock.t)
        finally:
            arb._cleanup()

    def test_out_of_order_heartbeat_is_ignored(self):
        arb, spawner, clock = make_arbiter(make_config(workers=1))
        try:
            arb._fill_capacity()
            worker = spawner.worker(1)
            worker.send_ready()
            arb._tick()
            worker.send_heartbeat(seq=5)
            arb._tick()
            first_seen = arb.table.get(1).last_seen
            clock.advance(0.4)
            worker.send_heartbeat(seq=4)  # stale
            arb._tick()
            self.assertEqual(arb.table.get(1).last_seen, first_seen)
            self.assertEqual(arb.table.get(1).out_of_order, 1)
        finally:
            arb._cleanup()


class RestartTests(unittest.TestCase):
    def test_crash_is_reaped_and_respawned_after_backoff(self):
        arb, spawner, clock = make_arbiter(make_config(workers=2))
        try:
            arb._fill_capacity()
            for wid in (1, 2):
                spawner.worker(wid).send_ready()
            arb._tick()
            self.assertEqual(arb.table.count(WorkerState.READY), 2)

            spawner.crash(1, code=1)
            arb._tick()
            self.assertEqual(len(arb.table.live()), 1)
            self.assertEqual(spawner.spawn_count, 2, "must wait for the backoff")

            clock.advance(0.6)  # base 0.5 * jitter 1.0
            arb._tick()
            self.assertEqual(spawner.spawn_count, 3)
            self.assertEqual(len(arb.table.live()), 2)
        finally:
            arb._cleanup()

    def test_boot_failure_is_not_restarted(self):
        cfg = make_config(workers=1)
        arb, spawner, clock = make_arbiter(cfg)
        try:
            arb._fill_capacity()
            spawner.worker(1).send_boot_failed(code=int(ExitCode.WORKER_BOOT))
            arb._tick()
            self.assertTrue(arb._stopping)
            self.assertEqual(arb._exit_code, int(ExitCode.WORKER_BOOT))
            self.assertEqual(spawner.spawn_count, 1)
        finally:
            arb._cleanup()

    def test_exit_three_before_ready_is_fatal_without_a_frame(self):
        """A worker that dies during import never sends BOOT_FAILED."""
        arb, spawner, clock = make_arbiter(make_config(workers=2))
        try:
            arb._fill_capacity()
            spawner.worker(1).send_ready()
            arb._tick()
            spawner.crash(2, code=int(ExitCode.APP_LOAD))
            arb._tick()
            self.assertTrue(arb._stopping)
            self.assertEqual(arb._exit_code, int(ExitCode.APP_LOAD))
        finally:
            arb._cleanup()

    def test_channel_eof_alone_triggers_replacement(self):
        """EOF is a faster death signal than waitpid."""
        arb, spawner, clock = make_arbiter(make_config(workers=2))
        try:
            arb._fill_capacity()
            for wid in (1, 2):
                spawner.worker(wid).send_ready()
            arb._tick()
            worker = spawner.worker(1)
            worker.hb_child.close()  # channel closes, no waitpid status yet
            arb._tick()
            self.assertIn(worker.pid, spawner.killed)
            self.assertEqual(len(arb.table.live()), 1)
            self.assertTrue(arb.table.get(1) is None)
        finally:
            arb._cleanup()

    def test_flapping_slows_down_restarts(self):
        """A worker that keeps dying before READY gets exponentially slower."""
        cfg = make_config(workers=1, flap_threshold=10, flap_window=60.0, restart_cap=4.0)
        arb, spawner, clock = make_arbiter(cfg)
        delays = []
        wid = 1
        try:
            for _ in range(3):
                arb._fill_capacity()
                spawner.crash(wid, code=1)  # dies during boot, never READY
                arb._tick()
                delays.append(arb._spawn_gate - clock.t)
                clock.advance(10.0)
                arb._tick()
                wid += 1
            self.assertEqual(delays, sorted(delays))
            self.assertLess(delays[0], delays[-1])
        finally:
            arb._cleanup()

    def test_crash_loop_aborts_the_pool(self):
        cfg = make_config(workers=1, flap_threshold=2, flap_window=60.0)
        arb, spawner, clock = make_arbiter(cfg)
        try:
            arb._fill_capacity()
            wid = 1
            for _ in range(3):
                spawner.worker(wid).send_ready()
                arb._tick()
                spawner.crash(wid, code=1)
                arb._tick()
                if arb._stopping:
                    break
                clock.advance(1.0)
                arb._tick()
                wid += 1
            self.assertTrue(arb._stopping)
            self.assertEqual(arb._exit_code, int(ExitCode.FATAL))
        finally:
            arb._cleanup()


class HealthEscalationTests(unittest.TestCase):
    def _one_ready(self, **overrides):
        cfg = make_config(workers=1, **overrides)
        arb, spawner, clock = make_arbiter(cfg)
        arb._fill_capacity()
        spawner.worker(1).send_ready()
        arb._tick()
        return arb, spawner, clock

    def test_silence_probes_then_drains_then_kills(self):
        arb, spawner, clock = self._one_ready()
        try:
            clock.advance(1.5)  # past heartbeat_timeout=1.0
            arb._tick()
            self.assertEqual(spawner.probed, [arb.table.get(1).pid])
            self.assertIs(arb.table.get(1).state, WorkerState.READY)

            clock.advance(0.3)  # past probe_grace=0.2
            arb._tick()
            self.assertIs(arb.table.get(1).state, WorkerState.DRAINING)

            clock.advance(1.2)  # past drain_grace=1.0
            arb._tick()
            self.assertIn(arb.table.get(1).pid, spawner.killed)
        finally:
            arb._cleanup()

    def test_probe_state_resets_when_the_worker_answers(self):
        """A recovered worker must be probed again on its next stall.

        If the probe timestamp survived the recovery, the next silence would
        look like "probe already ignored" and escalate straight to SIGTERM.
        """
        arb, spawner, clock = self._one_ready()
        try:
            clock.advance(1.5)
            arb._tick()
            self.assertEqual(len(spawner.probed), 1)

            spawner.worker(1).send_heartbeat(seq=0)
            arb._tick()
            self.assertIs(arb.table.get(1).state, WorkerState.READY)
            self.assertIsNone(arb.table.get(1).probe_sent_at)

            clock.advance(1.5)
            arb._tick()
            self.assertEqual(len(spawner.probed), 2)
            self.assertEqual(spawner.killed, [])
        finally:
            arb._cleanup()

    def test_boot_timeout_kills_without_probing(self):
        cfg = make_config(workers=1, boot_timeout=2.0)
        arb, spawner, clock = make_arbiter(cfg)
        try:
            arb._fill_capacity()
            clock.advance(2.5)
            arb._tick()
            self.assertIn(arb.table.get(1).pid, spawner.killed)
            self.assertEqual(spawner.probed, [])
        finally:
            arb._cleanup()

    def test_mass_silence_does_not_kill_anyone(self):
        arb, spawner, clock = make_arbiter(make_config(workers=2))
        try:
            arb._fill_capacity()
            for wid in (1, 2):
                spawner.worker(wid).send_ready()
            arb._tick()
            clock.advance(5.0)
            arb._tick()
            self.assertEqual(spawner.killed, [])
            self.assertEqual(spawner.probed, [])
            self.assertEqual(len(arb.table.live()), 2)
        finally:
            arb._cleanup()

    def test_probe_falls_through_when_signal_unsupported(self):
        """On Windows there is no SIGUSR1; escalation must not stall."""
        cfg = make_config(workers=1)
        arb, spawner, clock = make_arbiter(cfg)
        spawner.probe = lambda pid: False  # type: ignore[assignment]
        try:
            arb._fill_capacity()
            spawner.worker(1).send_ready()
            arb._tick()
            clock.advance(1.5)
            arb._tick()
            clock.advance(0.01)
            arb._tick()
            self.assertIs(arb.table.get(1).state, WorkerState.DRAINING)
        finally:
            arb._cleanup()


class ShutdownTests(unittest.TestCase):
    def _arb_with_ready_workers(self, workers=2):
        cfg = make_config(workers=workers, graceful_timeout=1.0, drain_grace=1.0)
        arb, spawner, clock = make_arbiter(cfg)
        spawner.auto_drain = True
        arb._fill_capacity()
        for wid in range(1, workers + 1):
            spawner.worker(wid).send_ready()
        arb._tick()
        return arb, spawner, clock

    def test_shutdown_sends_drain_and_exits_clean(self):
        arb, spawner, clock = self._arb_with_ready_workers()
        try:
            code = arb._shutdown()
            self.assertEqual(code, int(ExitCode.OK))
            self.assertEqual(arb.table.live(), [])
        finally:
            arb._cleanup()

    def test_drain_frame_carries_a_deadline(self):
        arb, spawner, clock = self._arb_with_ready_workers(workers=1)
        try:
            arb._shutdown()
            frames = spawner.worker(1).receive()
            drain = [f for f in frames if f.kind == Message.DRAIN]
            self.assertTrue(drain)
            self.assertEqual(drain[0].json()["deadline_ms"], 1000)
        finally:
            arb._cleanup()

    def test_interrupt_during_drain_escalates_and_flushes(self):
        import signal
        from unittest.mock import patch

        arb, spawner, clock = self._arb_with_ready_workers(workers=1)
        self.addCleanup(arb._cleanup)
        spawner.auto_drain = False
        arb._stopping = True
        arb._stop_signals = 1
        arb._hub.queue.append(signal.SIGINT)

        def poll(timeout):
            clock.advance(timeout)
            arb._tick()

        arb._poll_once = poll
        with patch.object(arb, "_flush_channels", wraps=arb._flush_channels) as flush:
            arb._shutdown()
            self.assertGreater(flush.call_count, 1)
        self.assertFalse(spawner.interrupted)
        self.assertTrue(spawner.killed)
        self.assertLess(clock.t - 1000, 1.0)

    def test_stubborn_worker_is_killed(self):
        cfg = make_config(workers=1, graceful_timeout=0.1, drain_grace=0.1)
        arb, spawner, clock = make_arbiter(cfg)
        spawner.auto_drain = False
        try:
            arb._fill_capacity()
            spawner.worker(1).send_ready()
            arb._tick()
            # The fake clock never advances, so the escalation deadlines are
            # driven by the real sleeps inside _poll_once; the worker never
            # exits, so the kill path must be reached explicitly.
            arb._force = True
            pid = arb.table.get(1).pid
            arb._shutdown()
            self.assertIn(pid, spawner.killed)
        finally:
            arb._cleanup()

    def test_forced_shutdown_asks_workers_to_abandon_work(self):
        """The second interrupt sends SHUTDOWN_NOW before SIGKILL.

        A killed process leaves the kernel to close its sockets; a worker that
        is told to abandon work first closes its listener and resets its
        connections, which is a visible close rather than silence.
        """
        cfg = make_config(workers=1, graceful_timeout=0.1, drain_grace=0.1)
        arb, spawner, clock = make_arbiter(cfg)
        spawner.auto_drain = True
        try:
            arb._fill_capacity()
            spawner.worker(1).send_ready()
            arb._tick()
            arb._force = True
            arb._shutdown()

            kinds = [frame.kind for frame in spawner.worker(1).receive()]
            self.assertIn(Message.SHUTDOWN_NOW, kinds)
            self.assertEqual(arb.table.live(), [])
        finally:
            arb._cleanup()

    def test_no_respawn_during_shutdown(self):
        arb, spawner, clock = self._arb_with_ready_workers(workers=1)
        try:
            arb._stop_signals = 1
            arb._stopping = True
            before = spawner.spawn_count
            arb._run_timers(clock.t)
            self.assertEqual(spawner.spawn_count, before)
        finally:
            arb._cleanup()


class PlannedExitTests(unittest.TestCase):
    """A rollout drains workers on purpose. That must not look like a crash.

    Regression: the drained worker exited with code 0, ``classify_exit`` called
    it a restart, and every replaced worker bumped ``_consecutive_failures`` and
    fed the flap detector. A rollout of five or more workers could therefore be
    declared a crash loop part-way through.
    """

    def _ready_arbiter(self, workers=1):
        cfg = make_config(workers=workers)
        arb, spawner, clock = make_arbiter(cfg)
        arb._fill_capacity()
        for wid in range(1, workers + 1):
            spawner.worker(wid).send_ready()
        arb._tick()
        return arb, spawner, clock

    def test_rollout_drain_marks_the_worker_as_a_planned_exit(self):
        arb, spawner, clock = self._ready_arbiter(workers=1)
        spawner.auto_drain = True
        try:
            # Exactly what _reload() does: bump first, then start the rollout
            # against the new version, so workers spawned earlier are "old".
            arb._config_version += 1
            arb._start_rollout(make_config(workers=1), clock.t)
            arb._drive_rollout(clock.t)  # SCALE_UP -> spawn the replacement
            spawner.worker(2).send_ready()
            arb._tick()
            arb._drive_rollout(clock.t)  # DRAIN_OLD -> drain worker 1

            old = arb.table.get(1)
            self.assertIsNotNone(old)
            self.assertTrue(old.expected_exit)
            self.assertIs(old.state, WorkerState.DRAINING)

            restarts, flaps = arb._restart_total, arb.flaps.count(clock.t)
            clock.advance(0.1)
            arb._tick()  # reap the drained worker

            self.assertIsNone(arb.table.get(1))
            self.assertEqual(arb._restart_total, restarts, "not an unexpected exit")
            self.assertEqual(arb.flaps.count(clock.t), flaps, "no flap recorded")
        finally:
            arb._cleanup()

    def test_a_drained_worker_is_not_respawned_by_the_restart_path(self):
        """The rollout owns the slot; a second spawn would break the surge budget."""
        arb, spawner, clock = self._ready_arbiter(workers=1)
        spawner.auto_drain = True
        try:
            # Exactly what _reload() does: bump first, then start the rollout
            # against the new version, so workers spawned earlier are "old".
            arb._config_version += 1
            arb._start_rollout(make_config(workers=1), clock.t)
            arb._drive_rollout(clock.t)
            spawner.worker(2).send_ready()
            arb._tick()
            arb._drive_rollout(clock.t)
            spawned = spawner.spawn_count

            clock.advance(0.1)
            arb._tick()
            self.assertEqual(spawner.spawn_count, spawned)
        finally:
            arb._cleanup()


class WatchedFileTests(unittest.TestCase):
    """A file change is only useful if it reaches the right mechanism.

    ``_load_candidate`` is stubbed with a fixed snapshot here so these tests
    answer one question only: given an *unchanged* config, does a code edit still
    reach new processes, and does a config edit still avoid them. The real
    loader is exercised end to end by
    ``test_supervised.SingleWorkerSupervisionTests.test_config_watching_works_with_one_worker``.
    """

    def setUp(self):
        self.dir = pathlib.Path(tempfile.mkdtemp(prefix="keel-watch-"))
        self.config_path = self.dir / "keel.toml"
        self.config_path.write_text("workers = 1\n", encoding="utf-8")
        self.code = self.dir / "src"
        self.code.mkdir()
        self.app = self.code / "app.py"
        self.app.write_text("v = 1\n", encoding="utf-8")

    def tearDown(self):
        for path in sorted(self.dir.rglob("*"), reverse=True):
            try:
                path.unlink()
            except (OSError, IsADirectoryError):
                pass
        try:
            self.dir.rmdir()
        except OSError:
            pass

    def _arbiter(self):
        cfg = make_config(
            workers=1,
            config_path=self.config_path,
            reload_dirs=(str(self.code),),
            reload_interval=1.0,
            reload_debounce=0.3,
        )
        arb, spawner, clock = make_arbiter(cfg)
        arb._watcher = ConfigWatcher(
            self.config_path,
            dirs=[str(self.code)],
            clock=clock,
            interval=1.0,
            debounce=0.3,
        )
        return arb, spawner, clock

    def _touch(self, path: pathlib.Path, text: str) -> None:
        path.write_text(text, encoding="utf-8")
        stamp = time.time() + 1
        os.utime(path, (stamp, stamp))

    def _start(self, arb, spawner):
        arb._fill_capacity()
        spawner.worker(1).send_ready()
        arb._tick()
        arb._tick()  # prime the watcher's baseline

    def _fire(self, arb, clock):
        clock.advance(1.0)
        arb._tick()  # detects the change and arms the debounce
        clock.advance(0.4)
        arb._tick()  # fires

    def test_reload_rebuilds_and_can_disable_the_watcher(self):
        arb, spawner, clock = self._arbiter()
        self.addCleanup(arb._cleanup)
        self._start(arb, spawner)
        arb._load_candidate = lambda: arb.cfg.merge(
            reload_dirs=(), reload_interval=2.0, reload_debounce=0.1
        )
        arb._request_reload("test")
        self.assertEqual(arb._watcher._dirs, [])
        self.assertEqual(arb._watcher._interval, 2)
        self.assertEqual(arb._watcher._debounce, 0.1)
        arb._load_candidate = lambda: arb.cfg.merge(reload_interval=0)
        arb._request_reload("test")
        self.assertIsNone(arb._watcher)

    def test_a_code_change_replaces_workers(self):
        """Nothing in the config changed, so only new processes can see it.

        Before this was wired up, editing a watched .py file diffed an unchanged
        snapshot, logged "configuration is unchanged" and did nothing at all -
        the knob existed and had no effect.
        """
        arb, spawner, clock = self._arbiter()
        try:
            self._start(arb, spawner)
            before = spawner.spawn_count
            arb._load_candidate = lambda: arb.cfg

            self._touch(self.app, "v = 2\n")
            self._fire(arb, clock)

            self.assertIsNotNone(arb._rollout, "a code change must replace workers")
            self.assertGreater(spawner.spawn_count, before)
        finally:
            arb._cleanup()

    def test_a_config_change_is_still_settled_by_diffing(self):
        """The same trigger must not turn a normal config edit into a rollout."""
        arb, spawner, clock = self._arbiter()
        try:
            self._start(arb, spawner)
            arb._load_candidate = lambda: arb.cfg.merge(log_level="debug")

            self._touch(self.config_path, "workers = 1\nlog_level = \"debug\"\n")
            self._fire(arb, clock)

            self.assertIsNone(arb._rollout, "a worker-only knob needs no new process")
            self.assertEqual(arb.cfg.log_level, "debug", "the master kept v-next")
            self.assertEqual(arb.table.get(1).config_version, 1)
        finally:
            arb._cleanup()

    def test_unsupported_preload_still_reloads_watched_code(self):
        arb, spawner, clock = self._arbiter()
        self.addCleanup(arb._cleanup)
        spawner.supports_preload = False
        arb.cfg = arb.cfg.merge(preload=True)
        arb._prepare_app()
        self.assertIsNone(arb._preloaded)
        self._start(arb, spawner)
        arb._load_candidate = lambda: arb.cfg
        self._touch(self.app, "v = 4\n")
        self._fire(arb, clock)
        self.assertIsNotNone(arb._rollout)
        self.assertGreater(spawner.spawn_count, 1)

    def test_preload_cannot_pick_up_a_code_change(self):
        """--preload imported the modules in the master; new workers inherit them."""
        arb, spawner, clock = self._arbiter()
        try:
            self._start(arb, spawner)
            arb.cfg = arb.cfg.merge(preload=True)
            arb._preloaded = object()
            arb._load_candidate = lambda: arb.cfg

            self._touch(self.app, "v = 3\n")
            clock.advance(1.0)
            arb._tick()
            clock.advance(0.4)
            with self.assertLogs("keel.supervisor.arbiter", level="WARNING") as logs:
                arb._tick()

            self.assertIsNone(arb._rollout)
            self.assertIn("preloaded", "\n".join(logs.output))
        finally:
            arb._cleanup()


class SignalTests(unittest.TestCase):
    def test_sigterm_requests_stop_without_forcing(self):
        import signal

        arb, spawner, clock = make_arbiter(make_config(workers=1))
        try:
            arb._hub.queue.append(int(signal.SIGTERM))
            arb._drain_signals(clock.t)
            self.assertTrue(arb._stopping)
            self.assertFalse(arb._force)
        finally:
            arb._cleanup()

    def test_second_interrupt_forces(self):
        import signal

        arb, spawner, clock = make_arbiter(make_config(workers=1))
        try:
            arb._hub.queue.extend([int(signal.SIGINT), int(signal.SIGINT)])
            arb._drain_signals(clock.t)
            self.assertTrue(arb._force)
        finally:
            arb._cleanup()

    def test_sighup_does_not_stop_the_master(self):
        import signal

        if not hasattr(signal, "SIGHUP"):  # pragma: no cover - Windows
            self.skipTest("no SIGHUP on this platform")
        arb, spawner, clock = make_arbiter(make_config(workers=1))
        try:
            arb._hub.queue.append(int(signal.SIGHUP))
            arb._drain_signals(clock.t)
            self.assertFalse(arb._stopping)
        finally:
            arb._cleanup()

    def test_sigwinch_is_recorded_but_does_not_replace_workers(self):
        """A terminal resize must not cost a rolling replacement.

        SIGWINCH does not exist on Windows, so the constant is injected: the
        handler looks it up with ``getattr`` at dispatch time, which is exactly
        the behaviour under test.
        """
        import signal
        from unittest import mock

        arb, spawner, clock = make_arbiter(make_config(workers=1))
        arb._fill_capacity()
        spawned = spawner.spawn_count
        try:
            with mock.patch.object(signal, "SIGWINCH", 28, create=True):
                with self.assertLogs("keel.supervisor.arbiter", level="INFO") as captured:
                    arb._hub.queue.append(28)
                    arb._drain_signals(clock.t)
                    arb._drain_signals(clock.t)  # a drag sends many of these

            self.assertIsNone(arb._rollout, "SIGWINCH must not start a rollout")
            self.assertEqual(spawner.spawn_count, spawned, "no worker was replaced")
            self.assertFalse(arb._stopping)
            self.assertEqual(arb._reloads_ok, 0)
            self.assertEqual(arb._reload_failures, {})

            messages = "\n".join(captured.output)
            self.assertIn("SIGWINCH ignored", messages)
            self.assertEqual(
                messages.count("SIGWINCH ignored (terminal resize)"),
                1,
                "the log line is throttled, not repeated per event",
            )
        finally:
            arb._cleanup()


class FdHygieneTests(unittest.TestCase):
    def test_closing_a_channel_forgets_its_fork_fds(self):
        """Stale fd numbers must not be closed in a later child.

        The kernel reuses descriptor numbers aggressively, so a registry entry
        for a dead worker can easily point at a live worker's channel. The
        arbiter must drop the numbers when it closes the channel.
        """
        arb, spawner, clock = make_arbiter(make_config(workers=1))
        try:
            arb._fill_capacity()
            channel = arb.table.get(1).channel
            spawner.register_close_fd(channel.ctl.sock.fileno())
            spawner.register_close_fd(channel.hb.sock.fileno())
            self.assertEqual(len(spawner._closing), 2)

            spawner.crash(1, code=1)
            arb._tick()
            self.assertEqual(spawner._closing, set())
        finally:
            arb._cleanup()


class ProtocolViolationTests(unittest.TestCase):
    def test_wrong_protocol_version_kills_the_worker(self):
        arb, spawner, clock = make_arbiter(make_config(workers=1))
        try:
            arb._fill_capacity()
            spawner.worker(1).hb_child.send_json(Message.HELLO, {"proto": 99, "wid": 1})
            arb._tick()
            self.assertIn(arb.table.get(1).pid, spawner.killed)
        finally:
            arb._cleanup()

    def test_mismatched_wid_kills_the_worker(self):
        arb, spawner, clock = make_arbiter(make_config(workers=1))
        try:
            arb._fill_capacity()
            spawner.worker(1).hb_child.send_json(Message.HELLO, {"proto": 1, "wid": 7})
            arb._tick()
            self.assertIn(arb.table.get(1).pid, spawner.killed)
        finally:
            arb._cleanup()


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
