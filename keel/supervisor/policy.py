"""Supervision policy - pure functions, no I/O.

Everything in this module is a function of ``(workers, now, policy)``. Keeping
the decisions pure is what makes the arbiter testable without processes: the
"I/O" (kill, fork, log) lives in ``arbiter.py`` and is driven by the intents
returned here.

The two rules that matter most:

* A single missed heartbeat must never kill a worker. Silence is only escalated
  after ``heartbeat_timeout`` and a probe attempt.
* If more than half of the ready workers go silent at the same instant, the
  master itself was probably descheduled (cgroup CPU throttling, stop-the-world
  GC in a sibling, VM steal). Killing workers in that situation is how a
  supervisor turns a 2-second stall into a full outage, so it degrades to a
  single warning instead.
"""

from __future__ import annotations

import enum
import random
from collections import deque
from dataclasses import dataclass
from typing import Callable, Iterable

from keel.errors import ExitCode
from keel.supervisor.worker_table import WorkerHandle, WorkerState


@dataclass(frozen=True)
class HealthPolicy:
    boot_timeout: float = 30.0
    heartbeat_timeout: float = 10.0
    probe_grace: float = 1.0
    drain_grace: float = 10.0

    @classmethod
    def from_config(cls, config) -> "HealthPolicy":
        return cls(
            boot_timeout=config.boot_timeout,
            heartbeat_timeout=config.effective_heartbeat_timeout,
            probe_grace=config.probe_grace,
            drain_grace=config.drain_grace,
        )


class IntentKind(enum.Enum):
    #: Ask the worker to dump its state (SIGUSR1). Purely diagnostic.
    PROBE = "probe"
    #: Transition the handle; no process interaction.
    MARK_UNRESPONSIVE = "mark_unresponsive"
    #: Ask for a graceful drain (control frame, SIGTERM as fallback).
    TERMINATE = "terminate"
    #: SIGKILL.
    KILL = "kill"
    #: Operator-visible warning, no process interaction.
    WARN = "warn"


@dataclass(frozen=True)
class Intent:
    kind: IntentKind
    wid: int | None
    reason: str


def evaluate_health(
    workers: Iterable[WorkerHandle],
    now: float,
    policy: HealthPolicy,
) -> list[Intent]:
    handles = list(workers)
    ready = [h for h in handles if h.state is WorkerState.READY]
    silent = [h for h in ready if h.silent_for(now) > policy.heartbeat_timeout]
    mass_silence = len(ready) >= 2 and len(silent) * 2 > len(ready)

    intents: list[Intent] = []
    if mass_silence:
        intents.append(
            Intent(
                IntentKind.WARN,
                None,
                f"{len(silent)}/{len(ready)} workers silent at once - "
                "assuming master stall, not worker failure",
            )
        )

    for h in handles:
        if h.state is WorkerState.BOOTING:
            if now - h.spawned_at > policy.boot_timeout:
                intents.append(Intent(IntentKind.KILL, h.wid, "boot_timeout"))
            continue

        if h.state is WorkerState.READY:
            if h.silent_for(now) <= policy.heartbeat_timeout:
                continue
            if mass_silence:
                continue
            if h.probe_sent_at is None:
                intents.append(Intent(IntentKind.PROBE, h.wid, "heartbeat_lost"))
            elif now - h.probe_sent_at > policy.probe_grace:
                intents.append(Intent(IntentKind.MARK_UNRESPONSIVE, h.wid, "probe_ignored"))
                intents.append(Intent(IntentKind.TERMINATE, h.wid, "unresponsive"))
            continue

        if h.state is WorkerState.UNRESPONSIVE:
            since = h.unresponsive_since if h.unresponsive_since is not None else now
            if now - since > policy.drain_grace:
                intents.append(Intent(IntentKind.KILL, h.wid, "unresponsive"))
            continue

        if h.state is WorkerState.DRAINING:
            since = h.drain_started_at if h.drain_started_at is not None else now
            if now - since > policy.drain_grace:
                intents.append(Intent(IntentKind.KILL, h.wid, "drain_timeout"))
            continue

    return intents


def backoff_delay(
    restart_count: int,
    *,
    base: float = 0.5,
    cap: float = 30.0,
    rand: Callable[[], float] = random.random,
) -> float:
    """Exponential backoff with jitter in ``[0.5, 1.5)``.

    Jitter is not cosmetic: without it, N workers that die together retry
    together and the load spike that killed them repeats on a fixed cadence.
    """
    exponent = min(max(restart_count - 1, 0), 16)
    nominal = min(base * (2**exponent), cap)
    return nominal * (0.5 + rand())


class RestartAction(enum.Enum):
    NONE = "none"
    RESTART = "restart"
    FATAL = "fatal"


#: Exits that mean "the code cannot start", not "the worker crashed".
BOOT_FAILURES = frozenset(
    {ExitCode.CONFIG, ExitCode.BIND, ExitCode.WORKER_BOOT, ExitCode.APP_LOAD}
)

#: Planned recycling: restart immediately, no backoff.
PLANNED_EXITS = frozenset({int(ExitCode.OK), int(ExitCode.MAX_REQUESTS)})


def classify_exit(handle: WorkerHandle, *, stopping: bool) -> RestartAction:
    if stopping or handle.expected_exit:
        return RestartAction.NONE
    if handle.ready_at is None and handle.exit_code in BOOT_FAILURES:
        # The application cannot even import. Restarting produces an infinite
        # loop of identical tracebacks; the only correct reaction is to fail
        # the whole process and let systemd/K8s apply their own backoff.
        return RestartAction.FATAL
    return RestartAction.RESTART


class FlapDetector:
    """Sliding-window restart counter.

    A worker that restarts 5 times in a minute is not "unlucky", it is broken.
    Once flapping is detected the arbiter raises the restart cap so the log
    stops filling up, and gives up entirely if the whole pool is flapping.
    """

    def __init__(self, *, window: float = 60.0, threshold: int = 5) -> None:
        self.window = window
        self.threshold = threshold
        self._events: deque[float] = deque()

    def record(self, now: float) -> None:
        self._events.append(now)
        self._trim(now)

    def count(self, now: float) -> int:
        self._trim(now)
        return len(self._events)

    def is_flapping(self, now: float) -> bool:
        return self.count(now) >= self.threshold

    def should_abort_pool(self, now: float, workers: int) -> bool:
        """Every slot restarted ``threshold`` times inside the window."""
        return self.count(now) >= self.threshold * max(workers, 1)

    def reset(self) -> None:
        self._events.clear()

    def _trim(self, now: float) -> None:
        cutoff = now - self.window
        while self._events and self._events[0] < cutoff:
            self._events.popleft()


__all__ = [
    "BOOT_FAILURES",
    "FlapDetector",
    "HealthPolicy",
    "Intent",
    "IntentKind",
    "PLANNED_EXITS",
    "RestartAction",
    "backoff_delay",
    "classify_exit",
    "evaluate_health",
]
