"""Change classification and the rolling replacement state machine.

Both are pure: no clock, no sockets, no processes. That is deliberate - the two
pieces that decide whether a reload drops traffic should be testable by feeding
them states, not by racing a real deployment.
"""

from __future__ import annotations

import unittest

from keel.config.classify import HOT_M, HOT_W, IMMUT, ROLL, class_of, diff
from keel.config.snapshot import Config
from keel.supervisor.rolling import Rollout, RolloutState, Step
from keel.supervisor.worker_table import WorkerHandle, WorkerState


class ClassificationTests(unittest.TestCase):
    def test_typical_edits_land_in_the_right_bucket(self):
        old = Config()
        new = old.merge(
            log_level="debug",      # hot-w
            request_timeout=5.0,    # hot-w
            heartbeat_timeout=3.0,  # hot-m
            threads=4,              # roll
        )
        changes = diff(old, new)
        self.assertEqual(set(changes.hot_w), {"log_level", "request_timeout"})
        self.assertEqual(set(changes.hot_m), {"heartbeat_timeout"})
        self.assertEqual(set(changes.roll), {"threads"})
        self.assertFalse(changes.immut)
        self.assertTrue(changes.needs_rollout)

    def test_no_change_is_empty(self):
        old = Config()
        self.assertTrue(diff(old, old.merge()).is_empty)
        self.assertFalse(diff(old, old.merge()).needs_rollout)

    def test_worker_count_is_hot_but_needs_a_rollout(self):
        old = Config(workers=2)
        changes = diff(old, old.merge(workers=4))
        self.assertEqual(changes.worker_count, (2, 4))
        self.assertFalse(changes.roll)
        self.assertTrue(changes.needs_rollout)
        self.assertIn("workers: 2 -> 4", changes.describe())

    def test_bind_address_is_immutable(self):
        old = Config(port=8000)
        changes = diff(old, old.merge(port=9000))
        self.assertEqual(set(changes.immut), {"port"})
        self.assertTrue(changes.blocked)
        self.assertIn("port", changes.why_blocked())

    def test_hot_w_only_reload_does_not_restart_workers(self):
        old = Config()
        changes = diff(old, old.merge(log_level="warning"))
        self.assertFalse(changes.needs_rollout)

    def test_unknown_fields_default_to_roll(self):
        # A field nobody classified must not be silently ignored.
        self.assertEqual(class_of("some_future_knob"), ROLL)
        self.assertEqual(class_of("log_level"), HOT_W)
        self.assertEqual(class_of("master_tick"), HOT_M)
        self.assertEqual(class_of("uds"), IMMUT)

    def test_bookkeeping_fields_are_not_diffed(self):
        old = Config()
        new = old.merge(log_level="debug")
        self.assertTrue(diff(old, new).hot_w)


def worker(wid: int, *, version: int, state=WorkerState.READY, spawned: float = 0.0):
    handle = WorkerHandle(
        wid=wid, pid=1000 + wid, generation=wid, spawned_at=spawned
    )
    handle.state = state
    handle.config_version = version
    if state is WorkerState.READY:
        handle.ready_at = spawned
    return handle


class RolloutTests(unittest.TestCase):
    def test_rollouts_converge_with_bounded_capacity(self):
        import math

        for target in range(1, 17):
            for initial in {1, target, target + 1, 2 * target}:
                for ratio in (0.25, 0.5, 0.75, 1.0):
                    floor = math.ceil(target * ratio)
                    surge = math.ceil(target / 4)
                    r = Rollout(target, 2, floor, surge)
                    live = [worker(i, version=1) for i in range(initial)]
                    for tick in range(100):
                        action, victim = r.step(live=live, now=tick, boot_timeout=10)
                        if action is Step.FINISHED:
                            break
                        if action is Step.SPAWN:
                            self.assertLess(len(live), target + surge)
                            live.append(worker(initial + tick, version=2))
                        elif action is Step.DRAIN:
                            live.remove(victim)
                            self.assertGreaterEqual(len(live), target)
                        else:
                            self.fail((initial, target, ratio, action, r.state))
                    self.assertIs(r.state, RolloutState.DONE)
                    self.assertEqual(len(live), target)
                    self.assertTrue(all(r.is_new(h) for h in live))

    def test_scale_up_before_anything_is_drained(self):
        rollout = Rollout(target=2, version=2, min_healthy=1, surge=1)
        live = [worker(1, version=1), worker(2, version=1)]
        action, _ = rollout.step(live=live, now=0.0, boot_timeout=10)
        self.assertIs(action, Step.SPAWN)

        # The first new worker is the probe: old workers are untouched.
        live.append(worker(3, version=2, state=WorkerState.BOOTING))
        action, _ = rollout.step(live=live, now=0.1, boot_timeout=10)
        self.assertIs(action, Step.WAIT)

        live[-1].state = WorkerState.READY
        live[-1].ready_at = 0.5
        action, victim = rollout.step(live=live, now=0.6, boot_timeout=10)
        self.assertIs(action, Step.DRAIN)
        self.assertEqual(victim.wid, 1, "the oldest worker should go first")

    def test_spare_slots_are_filled_before_draining(self):
        for target in (4, 8):
            with self.subTest(target=target):
                rollout = Rollout(target, 2, target // 2, surge=target // 4)
                live = [worker(i, version=1) for i in range(4)]
                live.append(worker(4, version=2))  # probe succeeded
                while len(live) < target + rollout.surge:
                    action, _ = rollout.step(live=live, now=0, boot_timeout=10)
                    self.assertIs(action, Step.SPAWN)
                    live.append(worker(len(live), version=2, state=WorkerState.BOOTING))
                if target == 8:
                    action, _ = rollout.step(live=live, now=1, boot_timeout=10)
                    self.assertIs(action, Step.WAIT)
                    for h in live:
                        h.mark_ready(2)
                action, victim = rollout.step(live=live, now=3, boot_timeout=10)
                self.assertIs(action, Step.DRAIN)
                self.assertFalse(rollout.is_new(victim))

    def test_rollout_that_cannot_progress_releases_capacity_control(self):
        r = Rollout(target=1, version=2, min_healthy=1)
        live = [worker(1, version=1, state=WorkerState.DRAINING), worker(2, version=2)]
        self.assertIs(r.step(live=live, now=0, boot_timeout=5)[0], Step.WAIT)
        self.assertIs(r.step(live=live, now=6, boot_timeout=5)[0], Step.FAILED)
        self.assertIn("no progress", r.abort_reason)

    def test_a_worker_that_never_becomes_ready_times_out(self):
        rollout = Rollout(target=1, version=2, min_healthy=1)
        live = [worker(1, version=1), worker(2, version=2, state=WorkerState.BOOTING)]
        action, _ = rollout.step(live=live, now=99.0, boot_timeout=10)
        self.assertIs(action, Step.FAILED)
        self.assertIn("did not become ready", rollout.abort_reason)

    def test_min_healthy_blocks_a_drain_that_would_leave_too_few(self):
        rollout = Rollout(target=1, version=2, min_healthy=1)
        rollout.state = RolloutState.DRAIN_OLD
        live = [worker(1, version=1)]  # one old worker, nothing new yet
        action, _ = rollout.step(live=live, now=0.0, boot_timeout=10)
        self.assertIs(action, Step.SPAWN)

    def test_only_one_drain_at_a_time(self):
        rollout = Rollout(target=3, version=2, min_healthy=1, max_draining=1)
        rollout.state = RolloutState.DRAIN_OLD
        live = [
            worker(1, version=1),
            worker(2, version=1, state=WorkerState.DRAINING),
            worker(3, version=2),
            worker(4, version=2),
        ]
        action, _ = rollout.step(live=live, now=0.0, boot_timeout=10)
        self.assertIs(action, Step.WAIT)

    def test_scale_down_removes_the_newest(self):
        rollout = Rollout(target=1, version=2, min_healthy=1)
        rollout.state = RolloutState.TRIM
        live = [
            worker(1, version=2, spawned=1.0),
            worker(2, version=2, spawned=2.0),
            worker(3, version=2, spawned=3.0),
        ]
        action, victim = rollout.step(live=live, now=10.0, boot_timeout=10)
        self.assertIs(action, Step.DRAIN)
        self.assertEqual(victim.wid, 3)

    def test_completes_when_only_target_new_workers_remain(self):
        rollout = Rollout(target=1, version=2, min_healthy=1)
        rollout.state = RolloutState.TRIM
        live = [worker(1, version=2)]
        action, _ = rollout.step(live=live, now=0.0, boot_timeout=10)
        self.assertIs(action, Step.FINISHED)
        self.assertIs(rollout.state, RolloutState.DONE)

    def test_full_happy_path_without_losing_capacity(self):
        """Drive the machine to completion and assert the floor was never broken."""
        rollout = Rollout(target=2, version=2, min_healthy=1, surge=1, max_draining=1)
        live = [worker(1, version=1, spawned=0), worker(2, version=1, spawned=0)]
        next_wid = 3
        now = 0.0
        floor = 2
        for _ in range(200):
            now += 0.1
            ready_before = [h for h in live if h.state is WorkerState.READY]
            action, handle = rollout.step(live=live, now=now, boot_timeout=10)
            if action is Step.SPAWN:
                live.append(worker(next_wid, version=2, state=WorkerState.BOOTING, spawned=now))
                next_wid += 1
            elif action is Step.DRAIN:
                # The invariant that makes this safe: a drain is only chosen
                # when the workers that remain are at or above the floor.
                if handle.state is WorkerState.READY:
                    self.assertGreaterEqual(
                        len(ready_before) - 1,
                        rollout.min_healthy,
                        "drained below min_healthy",
                    )
                handle.state = WorkerState.DRAINING
                handle.drain_started_at = now
            elif action is Step.FINISHED:
                break
            elif action is Step.FAILED:  # pragma: no cover - would be a bug
                self.fail(rollout.abort_reason)

            for handle in list(live):
                if handle.state is WorkerState.BOOTING and now - handle.spawned_at > 0.2:
                    handle.state = WorkerState.READY
                    handle.ready_at = now
                elif (
                    handle.state is WorkerState.DRAINING
                    and now - (handle.drain_started_at or now) > 0.3
                ):
                    live.remove(handle)  # the process exited

            ready = [h for h in live if h.state is WorkerState.READY]
            floor = min(floor, len(ready))
        self.assertIs(rollout.state, RolloutState.DONE)
        self.assertGreaterEqual(floor, rollout.target)
        self.assertEqual(
            sorted(h.wid for h in live if h.state is WorkerState.READY), [3, 4]
        )


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
