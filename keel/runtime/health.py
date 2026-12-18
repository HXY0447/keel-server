"""Worker-side liveness signals.

The heartbeat carries two things the master cannot observe from outside: how
late the event loop is running, and how much work is queued. Both are sampled
here.

``LoopLagMonitor`` runs at a much higher frequency than the heartbeat itself. A
2-second heartbeat that samples "now" would report 0 ms of lag for a 900 ms
stall that happened to finish before the sample; sampling at 100 ms and keeping
the worst value makes the stall visible in the next heartbeat.

The cost is ten wake-ups per second per worker, which is far cheaper than the
invisible stalls it exists to expose.
"""

from __future__ import annotations

import asyncio
import os
import sys

__all__ = ["LoopLagMonitor", "rss_kb"]


class LoopLagMonitor:
    def __init__(self, loop: asyncio.AbstractEventLoop, interval: float = 0.1) -> None:
        self.loop = loop
        self.interval = interval
        self._max_lag_ms = 0.0
        self._task: asyncio.Task | None = None

    def start(self) -> None:
        if self._task is None:
            self._task = self.loop.create_task(self._run())

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):  # pragma: no cover
                pass

    def take(self) -> int:
        """Worst lag since the previous call, in milliseconds."""
        value = int(self._max_lag_ms)
        self._max_lag_ms = 0.0
        return value

    @property
    def current(self) -> int:
        return int(self._max_lag_ms)

    async def _run(self) -> None:
        interval = self.interval
        expected = self.loop.time() + interval
        while True:
            await asyncio.sleep(max(0.0, expected - self.loop.time()))
            now = self.loop.time()
            lag = (now - expected) * 1000.0
            if lag > self._max_lag_ms:
                self._max_lag_ms = lag
            # Schedule from "now", not from the missed deadline: otherwise a
            # single long stall produces a burst of catch-up wake-ups.
            expected = now + interval


def rss_kb() -> int:
    """Resident set size in KiB, or 0 when unavailable.

    Deliberately dependency-free and best-effort: a missing value is reported as
    0 and the master treats it as "not sampled".
    """
    if sys.platform.startswith("linux"):
        try:
            with open("/proc/self/statm", "rb") as fh:
                fields = fh.read().split()
            pages = int(fields[1])
            return pages * os.sysconf("SC_PAGE_SIZE") // 1024
        except (OSError, IndexError, ValueError):  # pragma: no cover
            return 0
    if sys.platform == "darwin":
        try:
            import resource

            # macOS reports bytes; Linux reports kilobytes.
            return int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024)
        except Exception:  # pragma: no cover
            return 0
    return 0
