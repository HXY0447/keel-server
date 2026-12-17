"""Worker table identity and state transitions."""

from __future__ import annotations

import unittest

from keel.supervisor.worker_table import (
    LIVE_STATES,
    WorkerHandle,
    WorkerState,
    WorkerTable,
)


def make(wid=1, pid=100, state=WorkerState.BOOTING, spawned_at=10.0):
    return WorkerHandle(
        wid=wid,
        pid=pid,
        generation=wid,
        spawned_at=spawned_at,
        state=state,
        last_seen=spawned_at,
    )


class IdentityTests(unittest.TestCase):
    def test_identities_are_unique_and_monotonic(self):
        table = WorkerTable()
        ids = [table.next_identity() for _ in range(5)]
        self.assertEqual([w for w, _ in ids], [1, 2, 3, 4, 5])
        self.assertEqual(len({g for _, g in ids}), 5)

    def test_identity_is_never_reused_after_removal(self):
        table = WorkerTable()
        first, _ = table.next_identity()
        table.add(make(wid=first))
        table.remove(first)
        second, _ = table.next_identity()
        self.assertGreater(second, first)

    def test_lookup_by_pid(self):
        table = WorkerTable()
        table.add(make(wid=1, pid=111))
        table.add(make(wid=2, pid=222))
        self.assertEqual(table.by_pid(222).wid, 2)
        self.assertIsNone(table.by_pid(333))

    def test_counts_and_live_filter(self):
        table = WorkerTable()
        table.add(make(wid=1, pid=1, state=WorkerState.READY))
        table.add(make(wid=2, pid=2, state=WorkerState.EXITED))
        table.add(make(wid=3, pid=3, state=WorkerState.DRAINING))
        self.assertEqual(len(table), 3)
        self.assertEqual(len(table.live()), 2)
        self.assertEqual(table.count(WorkerState.EXITED), 1)
        self.assertEqual(table.describe(), "ready=1 draining=1 exited=1")

    def test_live_states_exclude_exited(self):
        self.assertNotIn(WorkerState.EXITED, LIVE_STATES)
        self.assertIn(WorkerState.UNRESPONSIVE, LIVE_STATES)


class TransitionTests(unittest.TestCase):
    def test_boot_to_ready_records_boot_time(self):
        h = make(spawned_at=10.0)
        h.mark_ready(10.25)
        self.assertIs(h.state, WorkerState.READY)
        self.assertEqual(h.boot_ms, 250)

    def test_ready_is_idempotent(self):
        h = make(spawned_at=10.0)
        h.mark_ready(10.1)
        h.mark_ready(12.0)
        self.assertEqual(h.ready_at, 10.1)

    def test_drain_after_ready(self):
        h = make()
        h.mark_ready(10.1)
        h.begin_drain(11.0)
        self.assertIs(h.state, WorkerState.DRAINING)
        self.assertEqual(h.drain_started_at, 11.0)

    def test_unresponsive_records_timestamp_once(self):
        h = make()
        h.mark_ready(10.1)
        h.mark_unresponsive(12.0)
        h.mark_unresponsive(13.0)
        self.assertIs(h.state, WorkerState.UNRESPONSIVE)
        self.assertEqual(h.unresponsive_since, 12.0)

    def test_exit_keeps_first_code(self):
        h = make()
        h.mark_exited(1.0, 0, None)
        h.mark_exited(2.0, None, 9)
        self.assertEqual(h.exit_code, 0)
        self.assertIsNone(h.exit_signal)

    def test_exit_from_eof_can_be_completed_by_reap(self):
        """EOF often arrives before waitpid; the code must still be recorded."""
        h = make()
        h.mark_exited(1.0, None, None)
        self.assertEqual(h.describe_exit(), "unknown")
        h.mark_exited(1.2, 7, None)
        self.assertEqual(h.describe_exit(), "code 7")

    def test_exited_handle_is_no_longer_live(self):
        h = make()
        h.mark_ready(10.1)
        h.mark_exited(11.0, 0, None)
        self.assertFalse(h.is_live)

    def test_silent_for(self):
        h = make(spawned_at=10.0)
        self.assertAlmostEqual(h.silent_for(13.5), 3.5)

    def test_begin_drain_after_exit_is_ignored(self):
        h = make()
        h.mark_exited(1.0, 0, None)
        h.begin_drain(2.0)
        self.assertIs(h.state, WorkerState.EXITED)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
