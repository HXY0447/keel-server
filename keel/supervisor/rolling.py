"""Rolling replacement, as a state machine the master's tick drives.

The design sketch for this is a blocking loop (spawn, wait, drain, wait). That
cannot be how the master works: while it waited, heartbeats would pile up and a
healthy worker would look silent. So the loop is unrolled into a ``step()`` that
is called once per tick and makes at most one decision.

The invariant that makes reload safe is *capacity*, not sequence:

* probe the replacement before retiring needed capacity. A shrinking pool
  may retire surplus workers first to respect the surge limit;
* never let ``ready`` drop below ``min_healthy``; if the next drain would do
  that, spawn another worker instead;
* at most ``max_draining`` old workers leave at once, so the remaining capacity
  is not eaten by drain latency;
* scale down from the *newest* worker: it has served the fewest requests, so it
  is the cheapest to lose.

The first two rules also give a free "preflight": the first new worker is the
probe. If it fails to import or fails to start (a boot error), the rollout aborts
without retiring any of the required old capacity.
"""

from __future__ import annotations

import enum
from dataclasses import dataclass

__all__ = ["Rollout", "RolloutState", "Step"]


class RolloutState(enum.Enum):
    SCALE_UP = "scale_up"
    DRAIN_OLD = "drain_old"
    TRIM = "trim"
    DONE = "done"
    ABORTED = "aborted"


class Step(enum.Enum):
    """What the arbiter should do after a step."""

    SPAWN = "spawn"
    DRAIN = "drain"
    WAIT = "wait"
    FINISHED = "finished"
    FAILED = "failed"


@dataclass
class Rollout:
    #: Workers wanted after the rollout completes.
    target: int
    #: Config version the new workers must run.
    version: int
    #: Minimum healthy workers to keep at all times.
    min_healthy: int
    #: Extra workers allowed beyond ``target`` while scaling up.
    surge: int = 1
    #: How many old workers may drain simultaneously.
    max_draining: int = 1
    state: RolloutState = RolloutState.SCALE_UP
    spawned: int = 0
    drained: int = 0
    started_at: float = 0.0
    #: Why we gave up, for the log line.
    abort_reason: str = ""

    #: Track time without a change in the worker set or health.
    last_progress: float | None = None
    last_state: tuple = ()

    # ---- queries -------------------------------------------------------
    def is_new(self, handle) -> bool:
        return getattr(handle, "config_version", 0) >= self.version

    def split(self, live):
        old = [h for h in live if not self.is_new(h)]
        new = [h for h in live if self.is_new(h)]
        return old, new

    # ---- the decision --------------------------------------------------
    def step(
        self, *, live, now: float, boot_timeout: float, stall_timeout: float | None = None
    ) -> tuple[Step, object | None]:
        """Return the single next action. ``live`` is the current worker list."""
        if self.state in (RolloutState.DONE, RolloutState.ABORTED):
            return Step.FINISHED, None

        old, new = self.split(live)
        from keel.supervisor.worker_table import WorkerState  # local: avoid a cycle

        new_ready = [h for h in new if h.state is WorkerState.READY]
        old_ready = [h for h in old if h.state is WorkerState.READY]
        draining = [h for h in old if h.state is WorkerState.DRAINING]
        booting = [h for h in new if h.state is WorkerState.BOOTING]

        # A new worker that failed to boot is a failed rollout, not a retry.
        # Retrying would flap: the same broken code is about to be spawned again.
        for handle in new:
            if handle.state is WorkerState.EXITED and handle.ready_at is None:
                self.state = RolloutState.ABORTED
                self.abort_reason = (
                    f"worker {handle.wid} exited before becoming ready "
                    f"(code={handle.exit_code}, signal={handle.exit_signal})"
                )
                return Step.FAILED, None

        overdue = [
            handle
            for handle in booting
            if now - handle.spawned_at > boot_timeout
        ]
        if overdue:
            self.state = RolloutState.ABORTED
            self.abort_reason = (
                f"worker {overdue[0].wid} did not become ready within "
                f"{boot_timeout:.0f}s"
            )
            return Step.FAILED, None

        # A rolling change can take many boot intervals, but an unchanged
        # worker set must not own capacity forever.
        snapshot = tuple(sorted((h.wid, h.state) for h in live))
        if self.last_progress is None or self.last_state != snapshot:
            self.last_progress = now
            self.last_state = snapshot
        elif now - self.last_progress > (stall_timeout or boot_timeout):
            self.abort_reason = "no progress during rolling replacement"
            self.state = RolloutState.ABORTED
            return Step.FAILED, None

        full = len(live) >= self.target + self.surge
        grow = Step.WAIT if full or len(new) >= self.target else Step.SPAWN

        # Probe with one ready replacement. When shrinking a full pool,
        # first retire only surplus capacity to make room for that probe.
        if self.state is RolloutState.SCALE_UP:
            if new_ready:
                self.state = RolloutState.DRAIN_OLD
            elif new:
                return Step.WAIT, None  # one probe at a time
            elif not full or len(old_ready) <= self.target:
                return grow, None

        if self.state in (RolloutState.SCALE_UP, RolloutState.DRAIN_OLD):
            if not old:
                self.state = RolloutState.TRIM
            else:
                if len(draining) >= self.max_draining:
                    return Step.WAIT, None
                if self.state is RolloutState.DRAIN_OLD and not new_ready:
                    return grow, None
                if len(new_ready) + len(old_ready) <= self.min_healthy:
                    return grow, None
                victim = min(
                    (h for h in old if h.state in (WorkerState.READY, WorkerState.BOOTING)),
                    key=lambda h: (h.spawned_at, h.wid),
                    default=None,
                )
                if victim is None:
                    # Every remaining old worker is already on its way out.
                    return Step.WAIT, None
                return Step.DRAIN, victim

        # Phase C: trim the surplus, newest first.
        if self.state is RolloutState.TRIM:
            if len(new) > self.target and len(new_ready) > self.target:
                victim = max(new_ready, key=lambda h: (h.spawned_at, h.wid))
                return Step.DRAIN, victim
            if len(new) < self.target:
                return Step.SPAWN, None
            if len(new_ready) == len(new) == self.target and not old:
                self.state = RolloutState.DONE
                return Step.FINISHED, None
            return Step.WAIT, None

        return Step.WAIT, None
