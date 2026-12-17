"""Bounded thread pool for the WSGI path.

``ThreadPoolExecutor`` alone is the wrong primitive here: its work queue is
unbounded, so a burst of slow requests turns into unbounded memory growth and
latency, and it has no way to say "I am full" *before* accepting more work.
Both properties matter for a server that shares one process with an event loop.

The rule this class enforces: at most ``max_workers + queue_limit`` requests are
either running or waiting. The next submission is rejected immediately so the
caller can answer 503 while the client is still there - queueing it would only
convert a fast failure into a slow one.
"""

from __future__ import annotations

import threading
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any, Callable


class PoolSaturated(Exception):
    """No slot for this task; the caller must shed load (503 + Retry-After)."""


class BoundedExecutor:
    """Thread pool with a hard ceiling on running + queued tasks."""

    __slots__ = (
        "_executor",
        "_slots",
        "_capacity",
        "_lock",
        "_running",
        "_queued",
        "_abandoned",
        "_saturated",
        "_closed",
        "_max_workers",
        "name",
    )

    def __init__(
        self,
        max_workers: int,
        queue_limit: int,
        *,
        name: str = "keel-wsgi",
    ) -> None:
        if max_workers < 1:
            raise ValueError("max_workers must be >= 1")
        self.name = name
        self._max_workers = max_workers
        self._capacity = max_workers + max(0, queue_limit)
        self._executor = ThreadPoolExecutor(
            max_workers=max_workers, thread_name_prefix=name
        )
        self._slots = threading.BoundedSemaphore(self._capacity)
        self._lock = threading.Lock()
        self._running = 0
        self._queued = 0
        self._abandoned = 0
        self._saturated = 0
        self._closed = False

    # ---- introspection -------------------------------------------------
    @property
    def running(self) -> int:
        return self._running

    @property
    def queued(self) -> int:
        return self._queued

    @property
    def abandoned(self) -> int:
        return self._abandoned

    @property
    def saturated_total(self) -> int:
        return self._saturated

    @property
    def capacity(self) -> int:
        return self._capacity

    @property
    def max_workers(self) -> int:
        return self._max_workers

    @property
    def closed(self) -> bool:
        return self._closed

    # ---- submission ----------------------------------------------------
    def submit(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Future:
        """Run ``fn`` in the pool or raise :class:`PoolSaturated`."""
        if not self._slots.acquire(blocking=False):
            with self._lock:
                self._saturated += 1
            raise PoolSaturated(
                f"{self.name}: {self._running} running, {self._queued} queued"
            )
        with self._lock:
            if self._closed:
                self._slots.release()
                self._saturated += 1
                raise PoolSaturated(f"{self.name}: pool is shut down")
            self._queued += 1

        def run() -> Any:
            with self._lock:
                self._queued -= 1
                self._running += 1
            try:
                return fn(*args, **kwargs)
            finally:
                with self._lock:
                    self._running -= 1
                self._slots.release()

        try:
            return self._executor.submit(run)
        except RuntimeError as exc:  # pragma: no cover - shutdown race
            with self._lock:
                self._queued -= 1
                self._saturated += 1
            self._slots.release()
            raise PoolSaturated(f"{self.name}: executor is shut down") from exc

    # ---- accounting ----------------------------------------------------
    def note_abandoned(self) -> None:
        """A request was given up on while its thread may still be running."""
        with self._lock:
            self._abandoned += 1

    def thread_finished_after_abandon(self) -> None:
        """The thread that was abandoned finally returned."""
        with self._lock:
            if self._abandoned > 0:
                self._abandoned -= 1

    # ---- lifecycle -----------------------------------------------------
    def shutdown(self, *, wait: bool = True, timeout: float | None = None) -> None:
        with self._lock:
            self._closed = True
            # Threads that are already running keep their slots; nothing new can
            # be admitted, and the loop stops calling submit() before this runs.
            self._slots = threading.BoundedSemaphore(1)
        self._executor.shutdown(wait=wait, cancel_futures=True)
        if wait and timeout is not None:  # pragma: no cover - informative only
            for thread in list(getattr(self._executor, "_threads", ())):
                thread.join(timeout)


__all__ = ["BoundedExecutor", "PoolSaturated"]
