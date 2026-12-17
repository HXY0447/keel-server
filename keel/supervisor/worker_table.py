"""Worker bookkeeping for the Master.

``wid`` is a monotonically increasing identity that is *never* reused. PIDs are
reused by the kernel, sometimes within seconds, and the metrics aggregator keys
retired counters by worker identity - reusing either would silently merge two
lifetimes of counters into one series.

Note: the design document lists a ``SPAWNED`` state between fork and BOOTING.
It is collapsed into ``BOOTING`` here because both spawners return the pid
synchronously, so ``SPAWNED`` would never be observable by anything but a test.
"""

from __future__ import annotations

import enum
from dataclasses import dataclass, field
from typing import Iterator


class WorkerState(enum.Enum):
    BOOTING = "booting"
    READY = "ready"
    DRAINING = "draining"
    UNRESPONSIVE = "unresponsive"
    EXITED = "exited"


#: States that occupy a worker slot.
LIVE_STATES = frozenset(
    {
        WorkerState.BOOTING,
        WorkerState.READY,
        WorkerState.DRAINING,
        WorkerState.UNRESPONSIVE,
    }
)


@dataclass
class WorkerHandle:
    wid: int
    pid: int
    generation: int
    spawned_at: float
    state: WorkerState = WorkerState.BOOTING
    ready_at: float | None = None
    last_seen: float = 0.0
    hb_seq: int = -1
    restart_count: int = 0
    exit_code: int | None = None
    exit_signal: int | None = None
    probe_sent_at: float | None = None
    unresponsive_since: float | None = None
    drain_started_at: float | None = None
    inflight: int = 0
    loop_lag_ms: int = 0
    expected_exit: bool = False
    boot_error: str | None = None
    eof_seen: bool = False
    exit_handled: bool = False
    out_of_order: int = 0
    #: Config snapshot this worker was *started* with. The rolling replacement
    #: uses it to tell old from new, so nothing may rewrite it afterwards - a
    #: HOT-W update changes what a worker runs, not what it booted with.
    config_version: int = 0
    #: Last config version this worker acknowledged applying in place.
    acked_version: int = 0
    channel: object | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if not self.last_seen:
            self.last_seen = self.spawned_at

    # ---- transitions ---------------------------------------------------
    def mark_ready(self, now: float) -> None:
        if self.state is not WorkerState.BOOTING:
            return
        self.state = WorkerState.READY
        self.ready_at = now
        self.last_seen = now
        self.probe_sent_at = None

    def begin_drain(self, now: float) -> None:
        if self.state in (WorkerState.EXITED, WorkerState.DRAINING):
            return
        self.state = WorkerState.DRAINING
        self.drain_started_at = now
        self.probe_sent_at = None

    def mark_unresponsive(self, now: float) -> None:
        if self.state in (WorkerState.EXITED, WorkerState.UNRESPONSIVE):
            return
        self.state = WorkerState.UNRESPONSIVE
        self.unresponsive_since = now

    def mark_exited(self, now: float, code: int | None = None, sig: int | None = None) -> None:
        if self.state is WorkerState.EXITED:
            # First observation wins, but an "unknown" exit (EOF seen before
            # waitpid) may be completed later. A known status is never
            # overwritten: exit-by-signal and exit-by-code are exclusive.
            if self.exit_code is None and self.exit_signal is None:
                self.exit_code = code
                self.exit_signal = sig
            return
        self.state = WorkerState.EXITED
        self.exit_code = code
        self.exit_signal = sig

    # ---- queries -------------------------------------------------------
    @property
    def is_live(self) -> bool:
        return self.state in LIVE_STATES

    @property
    def boot_ms(self) -> int | None:
        if self.ready_at is None:
            return None
        return int((self.ready_at - self.spawned_at) * 1000)

    def silent_for(self, now: float) -> float:
        return now - self.last_seen

    def describe_exit(self) -> str:
        if self.exit_signal is not None:
            return f"signal {self.exit_signal}"
        if self.exit_code is not None:
            return f"code {self.exit_code}"
        return "unknown"


class WorkerTable:
    def __init__(self) -> None:
        self._by_wid: dict[int, WorkerHandle] = {}
        self._next_wid = 0
        self._generation = 0

    # ---- identity ------------------------------------------------------
    def next_identity(self) -> tuple[int, int]:
        """Allocate ``(wid, generation)``. Both are monotonic and unique."""
        self._next_wid += 1
        self._generation += 1
        return self._next_wid, self._generation

    # ---- mutation ------------------------------------------------------
    def add(self, handle: WorkerHandle) -> WorkerHandle:
        self._by_wid[handle.wid] = handle
        return handle

    def remove(self, wid: int) -> WorkerHandle | None:
        return self._by_wid.pop(wid, None)

    def clear(self) -> None:
        self._by_wid.clear()

    # ---- lookup --------------------------------------------------------
    def get(self, wid: int) -> WorkerHandle | None:
        return self._by_wid.get(wid)

    def by_pid(self, pid: int) -> WorkerHandle | None:
        for handle in self._by_wid.values():
            if handle.pid == pid:
                return handle
        return None

    def live(self) -> list[WorkerHandle]:
        return [h for h in self._by_wid.values() if h.is_live]

    def exited(self) -> list[WorkerHandle]:
        return [h for h in self._by_wid.values() if h.state is WorkerState.EXITED]

    def count(self, state: WorkerState) -> int:
        return sum(1 for h in self._by_wid.values() if h.state is state)

    def __len__(self) -> int:
        return len(self._by_wid)

    def __iter__(self) -> Iterator[WorkerHandle]:
        return iter(list(self._by_wid.values()))

    def __contains__(self, wid: object) -> bool:
        return wid in self._by_wid

    def describe(self) -> str:
        parts = []
        for state in WorkerState:
            n = self.count(state)
            if n:
                parts.append(f"{state.value}={n}")
        return " ".join(parts) or "empty"


__all__ = ["LIVE_STATES", "WorkerHandle", "WorkerState", "WorkerTable"]
