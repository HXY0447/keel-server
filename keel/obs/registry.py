"""Metric registry.

The registry is the *per-process* store. It never tries to be global: in a
supervised deployment each worker has its own, and the master merges snapshots
(``supervisor.metrics_hub``). Keeping that boundary sharp is what makes worker
restarts a solvable problem instead of a corrupted counter.

``export()`` is the only door to the outside world, and it returns a plain
:class:`~keel.obs.snapshot.Snapshot` so that rendering, transport and merging
can be tested without a registry.
"""

from __future__ import annotations

import threading
from typing import Any, Sequence

from keel.obs.metric import Counter, Gauge, Histogram, Labels, Metric
from keel.obs.snapshot import (
    COUNTER,
    GAUGE,
    HISTOGRAM,
    Family,
    MetricMeta,
    Snapshot,
    render_prometheus as _render,
)

#: Series dropped into ``__other__`` because a family hit ``max_series``.
#: ``keel.obs.metric`` documents this name as the operator-visible signal; this
#: is where it is actually registered.
CARDINALITY_OVERFLOW = "keel_metrics_cardinality_overflow_total"


class MetricsRegistry:
    def __init__(self, *, max_series: int = 500) -> None:
        self._metrics: dict[str, Metric] = {}
        self._lock = threading.Lock()
        #: Per-family series budget. A family that exceeds it folds new series
        #: into ``__other__`` and reports the overflow.
        self._max_series = max_series

    def _get(self, name: str, factory) -> Any:
        with self._lock:
            metric = self._metrics.get(name)
            if metric is None:
                metric = factory()
                self._metrics[name] = metric
            return metric

    def counter(self, name: str, help: str = "", labelnames: Sequence[str] = ()) -> Counter:
        return self._get(
            name,
            lambda: Counter(name, help, labelnames, max_series=self._max_series),
        )

    def gauge(self, name: str, help: str = "", labelnames: Sequence[str] = ()) -> Gauge:
        return self._get(
            name,
            lambda: Gauge(name, help, labelnames, max_series=self._max_series),
        )

    def histogram(
        self,
        name: str,
        help: str = "",
        labelnames: Sequence[str] = (),
        buckets: Sequence[float] | None = None,
    ) -> Histogram:
        return self._get(
            name,
            lambda: Histogram(
                name, help, labelnames, buckets, max_series=self._max_series
            ),
        )

    def metrics(self) -> list[Metric]:
        with self._lock:
            return list(self._metrics.values())

    # ---- export --------------------------------------------------------
    def export(self) -> Snapshot:
        """A consistent-enough copy for transport and merging.

        Not atomic across families: a request that finishes between two
        ``samples()`` calls will be counted in one family and not the other.
        That is acceptable (and unavoidable without a global stop-the-world);
        Prometheus tolerates it because the next scrape corrects it.
        """
        snapshot = Snapshot()
        overflowed = 0
        for metric in self.metrics():
            kind = metric.kind
            if kind not in (COUNTER, GAUGE, HISTOGRAM):  # pragma: no cover - defensive
                kind = GAUGE
            meta = MetricMeta(
                name=metric.name,
                kind=kind,
                help=metric.help,
                labelnames=metric.labelnames,
                buckets=tuple(getattr(metric, "buckets", ())),
            )
            samples = metric.samples()
            if kind == HISTOGRAM:
                samples = {key: list(value) for key, value in samples.items()}
            snapshot.families[metric.name] = Family(meta, samples)
            overflowed += metric.overflow
        snapshot.overflowed = overflowed
        # Export the budget counter as a real family. Folded series are the one
        # failure mode a metrics endpoint has that is invisible by construction:
        # the series the operator wanted is simply missing from the output.
        # Always exported, even at zero, so the metric does not vanish and
        # reappear (metrics_hub relies on the same rule when merging).
        snapshot.families[CARDINALITY_OVERFLOW] = Family(
            MetricMeta(
                CARDINALITY_OVERFLOW,
                COUNTER,
                "Series folded into __other__ by the per-family cardinality budget",
            ),
            {(): float(overflowed)},
        )
        return snapshot

    def snapshot(self) -> dict[str, dict[Labels, Any]]:
        return {m.name: m.samples() for m in self.metrics()}

    def render_prometheus(self) -> str:
        return _render(self.export())


__all__ = ["CARDINALITY_OVERFLOW", "MetricsRegistry"]
