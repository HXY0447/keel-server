"""Health evaluation, backoff and flap detection - all pure functions."""

from __future__ import annotations

import unittest

from keel.errors import ExitCode
from keel.supervisor.policy import (
    HealthPolicy,
    FlapDetector,
    IntentKind,
    RestartAction,
    backoff_delay,
    classify_exit,
    evaluate_health,
)
from keel.supervisor.worker_table import WorkerHandle, WorkerState


def handle(wid=1, *, state=WorkerState.READY, spawned_at=0.0, last_seen=0.0, pid=None):
    h = WorkerHandle(
        wid=wid,
        pid=pid if pid is not None else 1000 + wid,
        generation=wid,
        spawned_at=spawned_at,
        state=state,
        last_seen=last_seen,
    )
    if state is WorkerState.READY:
        h.ready_at = spawned_at
    return h


def kinds(intents):
    return [(i.kind, i.wid) for i in intents]


class BackoffTests(unittest.TestCase):
    def test_first_retry_uses_base(self):
        delay = backoff_delay(1, base=0.5, cap=30.0, rand=lambda: 0.5)
        self.assertAlmostEqual(delay, 0.5 * 1.0)

    def test_grows_exponentially(self):
        d1 = backoff_delay(1, base=0.5, rand=lambda: 0.5)
        d2 = backoff_delay(2, base=0.5, rand=lambda: 0.5)
        d3 = backoff_delay(3, base=0.5, rand=lambda: 0.5)
        self.assertLess(d1, d2)
        self.assertLess(d2, d3)

    def test_capped(self):
        delay = backoff_delay(50, base=0.5, cap=30.0, rand=lambda: 1.0)
        self.assertEqual(delay, 30.0 * 1.5)

    def test_jitter_bounds(self):
        # restart_count=3 -> nominal 1.0 * 2**2 = 4.0, jittered into [2.0, 6.0)
        low = backoff_delay(3, base=1.0, cap=30.0, rand=lambda: 0.0)
        high = backoff_delay(3, base=1.0, cap=30.0, rand=lambda: 0.999)
        self.assertAlmostEqual(low, 2.0)
        self.assertAlmostEqual(high, 4.0 * 1.499)

    def test_zero_count_behaves_like_first(self):
        self.assertEqual(
            backoff_delay(0, base=2.0, rand=lambda: 0.5),
            backoff_delay(1, base=2.0, rand=lambda: 0.5),
        )


class HealthEvaluationTests(unittest.TestCase):
    policy = HealthPolicy(boot_timeout=30.0, heartbeat_timeout=10.0, probe_grace=1.0, drain_grace=5.0)

    def test_healthy_worker_produces_nothing(self):
        h = handle(last_seen=100.0)
        self.assertEqual(evaluate_health([h], 101.0, self.policy), [])

    def test_booting_past_timeout_is_killed(self):
        h = handle(state=WorkerState.BOOTING, spawned_at=0.0)
        intents = evaluate_health([h], 31.0, self.policy)
        self.assertEqual(kinds(intents), [(IntentKind.KILL, 1)])
        self.assertEqual(intents[0].reason, "boot_timeout")

    def test_booting_within_timeout_is_left_alone(self):
        h = handle(state=WorkerState.BOOTING, spawned_at=0.0)
        self.assertEqual(evaluate_health([h], 29.0, self.policy), [])

    def test_silent_worker_is_probed_first(self):
        h = handle(last_seen=100.0)
        intents = evaluate_health([h], 111.0, self.policy)
        self.assertEqual(kinds(intents), [(IntentKind.PROBE, 1)])

    def test_probe_is_escalated_after_grace(self):
        h = handle(last_seen=100.0)
        h.probe_sent_at = 111.0
        intents = evaluate_health([h], 112.5, self.policy)
        self.assertEqual(
            kinds(intents),
            [(IntentKind.MARK_UNRESPONSIVE, 1), (IntentKind.TERMINATE, 1)],
        )

    def test_unresponsive_worker_is_killed_after_drain_grace(self):
        h = handle(last_seen=100.0, state=WorkerState.UNRESPONSIVE)
        h.unresponsive_since = 112.0
        self.assertEqual(evaluate_health([h], 116.0, self.policy), [])
        intents = evaluate_health([h], 117.5, self.policy)
        self.assertEqual(kinds(intents), [(IntentKind.KILL, 1)])
        self.assertEqual(intents[0].reason, "unresponsive")

    def test_draining_worker_is_killed_after_grace(self):
        h = handle(state=WorkerState.DRAINING)
        h.drain_started_at = 100.0
        self.assertEqual(evaluate_health([h], 104.0, self.policy), [])
        self.assertEqual(kinds(evaluate_health([h], 106.0, self.policy)), [(IntentKind.KILL, 1)])

    def test_mass_silence_is_not_punished(self):
        """More than half the pool silent at once => master stall, not workers."""
        now = 200.0
        workers = [handle(wid=i, last_seen=100.0) for i in (1, 2, 3, 4)]
        workers[0].last_seen = now - 0.5  # one worker is clearly fine
        intents = evaluate_health(workers, now, self.policy)
        self.assertEqual([i.kind for i in intents], [IntentKind.WARN])
        self.assertIsNone(intents[0].wid)

    def test_single_dead_worker_among_many_is_still_handled(self):
        now = 200.0
        workers = [handle(wid=i, last_seen=now - 0.5) for i in (1, 2, 3, 4)]
        workers[0].last_seen = 100.0
        intents = evaluate_health(workers, now, self.policy)
        self.assertEqual(kinds(intents), [(IntentKind.PROBE, 1)])

    def test_mass_silence_needs_at_least_two_workers(self):
        """A single worker going quiet is a worker problem, not a master stall."""
        h = handle(wid=1, last_seen=100.0)
        intents = evaluate_health([h], 200.0, self.policy)
        self.assertEqual(kinds(intents), [(IntentKind.PROBE, 1)])

    def test_boot_timeout_still_applies_during_mass_silence(self):
        now = 200.0
        ready = [handle(wid=i, last_seen=100.0) for i in (1, 2)]
        booting = handle(wid=3, state=WorkerState.BOOTING, spawned_at=0.0)
        intents = evaluate_health(ready + [booting], now, self.policy)
        self.assertIn((IntentKind.KILL, 3), kinds(intents))
        self.assertIn(IntentKind.WARN, [i.kind for i in intents])

    def test_multiple_failures_produce_one_lesson_each(self):
        now = 500.0
        booting = handle(wid=1, state=WorkerState.BOOTING, spawned_at=0.0)
        silent = handle(wid=2, last_seen=480.0, state=WorkerState.UNRESPONSIVE)
        silent.unresponsive_since = 480.0
        intents = evaluate_health([booting, silent], now, self.policy)
        self.assertEqual(
            kinds(intents),
            [(IntentKind.KILL, 1), (IntentKind.KILL, 2)],
        )


class FlapTests(unittest.TestCase):
    def test_counts_within_window(self):
        fd = FlapDetector(window=60.0, threshold=3)
        for t in (0.0, 10.0, 20.0):
            fd.record(t)
        self.assertEqual(fd.count(21.0), 3)
        self.assertTrue(fd.is_flapping(21.0))

    def test_window_slides(self):
        fd = FlapDetector(window=60.0, threshold=3)
        for t in (0.0, 10.0, 20.0):
            fd.record(t)
        self.assertEqual(fd.count(100.0), 0)
        self.assertFalse(fd.is_flapping(100.0))

    def test_pool_abort_requires_every_slot(self):
        fd = FlapDetector(window=60.0, threshold=2)
        for t in (0.0, 1.0):
            fd.record(t)
        self.assertFalse(fd.should_abort_pool(2.0, workers=4))
        for t in (2.0, 3.0, 4.0, 5.0, 6.0, 6.5):
            fd.record(t)
        # 8 restarts inside the window == threshold(2) * workers(4)
        self.assertTrue(fd.should_abort_pool(7.0, workers=4))


class ClassifyExitTests(unittest.TestCase):
    def _exited(self, code, *, ready=True):
        h = handle()
        if not ready:
            h.ready_at = None
        h.exit_code = code
        return h

    def test_planned_exit_restarts(self):
        self.assertIs(classify_exit(self._exited(0), stopping=False), RestartAction.RESTART)

    def test_boot_failure_is_fatal(self):
        h = self._exited(int(ExitCode.WORKER_BOOT), ready=False)
        self.assertIs(classify_exit(h, stopping=False), RestartAction.FATAL)
        h2 = self._exited(int(ExitCode.APP_LOAD), ready=False)
        self.assertIs(classify_exit(h2, stopping=False), RestartAction.FATAL)

    def test_boot_failure_after_ready_is_restarted(self):
        """A worker that served traffic and later exited 3 must be restarted."""
        h = self._exited(int(ExitCode.WORKER_BOOT), ready=True)
        self.assertIs(classify_exit(h, stopping=False), RestartAction.RESTART)

    def test_shutdown_never_restarts(self):
        h = self._exited(int(ExitCode.FATAL))
        self.assertIs(classify_exit(h, stopping=True), RestartAction.NONE)

    def test_expected_exit_never_restarts(self):
        h = self._exited(0)
        h.expected_exit = True
        self.assertIs(classify_exit(h, stopping=False), RestartAction.NONE)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
