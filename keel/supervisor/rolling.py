"""Rolling replacement, as a state machine the master's tick drives.

The design sketch for this is a blocking loop (spawn, wait, drain, wait). That
cannot be how the master works: while it waited, heartbeats would pile up and a
healthy worker would look silent. So the loop is unrolled into a ``step()`` that
is called once per tick and makes at most one decision.

The invariant that makes reload safe is *capacity*, not sequence:

* scale up first, and if a new worker cannot boot, abort **before** any old
  worker is touched - old workers keep serving the whole time;
* never let ``ready`` drop below ``min_healthy``; if the next drain would do
  that, spawn another worker instead;
* at most ``max_draining`` old workers leave at once, so the remaining capacity
  is not eaten by drain latency;
* scale down from the *newest* worker: it has served the fewest requests, so it
  is the cheapest to lose.

The first two rules also give a free "preflight": the first new worker is the
probe. If it fails to import or fails to start (exit 3/4), the rollout aborts
with every old worker still in rotation - the failure never reaches traffic.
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
    #: Handle spawned by the previous ``SPAWN`` decision, if any.
    pending_wid: int | None = None
    state: RolloutState = RolloutState.SCALE_UP
    spawned: int = 0
    drained: int = 0
    started_at: float = 0.0
    #: Why we gave up, for the log line.
    abort_reason: str = ""

    # ---- queries -------------------------------------------------------
    def is_new(self, handle) -> bool:
        return getattr(handle, "config_version", 0) >= self.version

    def split(self, live):
        old = [h for h in live if not self.is_new(h)]
        new = [h for h in live if self.is_new(h)]
        return old, new

    # ---- the decision --------------------------------------------------
    def step(self, *, live, now: float, boot_timeout: float) -> tuple[Step, object | None]:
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

        self.pending_wid = None

        # Phase A: enough new capacity before anything is retired.
        if self.state is RolloutState.SCALE_UP:
            wanted = min(self.target, max(1, self.min_healthy))
            if len(new_ready) >= wanted:
                self.state = RolloutState.DRAIN_OLD
            elif len(live) >= self.target + self.surge:
                # The surge budget is about *live* workers, not just new ones:
                # two old plus two new already exceeds target + surge.
                return Step.WAIT, None
            else:
                return Step.SPAWN, None

        # Phase B: retire the old, oldest first, capacity permitting.
        if self.state is RolloutState.DRAIN_OLD:
            if not old:
                self.state = RolloutState.TRIM
            else:
                if not new_ready:
                    # Nothing to replace it with: dropping this one would take
                    # capacity to zero.
                    return Step.SPAWN, None
                keep = (len(new_ready) + len(old_ready)) - 1
                if keep < self.min_healthy:
                    # Dropping this one would go under the floor; grow instead.
                    return Step.SPAWN, None
                if len(draining) >= self.max_draining:
                    return Step.WAIT, None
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
            if len(new_ready) >= self.target and not old:
                self.state = RolloutState.DONE
                return Step.FINISHED, None
            return Step.WAIT, None

        return Step.WAIT, None
