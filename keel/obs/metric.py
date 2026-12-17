"""Minimal metric primitives.

* Every sample is keyed by a *label tuple in a fixed order*, never by a dict.
  A stable key shape is what lets the master merge shards without re-deriving
  label names.
* Histograms expose cumulative bucket counts, not quantiles. Quantiles are a
  server-side concern (``histogram_quantile``); bucket counts are the only
  representation that is associative under summation across processes.
* Counters store absolute values. Monotonicity across worker restarts is a
  *master-side* problem solved by retired accumulation, not something a counter
  can solve locally.
"""

from __future__ import annotations

import threading
from typing import Sequence

DEFAULT_BUCKETS: tuple[float, ...] = (
    0.0005, 0.001, 0.0025, 0.005, 0.01,
    0.025, 0.05, 0.1, 0.25, 0.5,
    1.0, 2.5, 5.0, 10.0, 30.0,
)

Labels = tuple[str, ...]


class Metric:
    __slots__ = ("name", "help", "labelnames", "_values", "_lock", "max_series", "overflow")

    kind = "untyped"

    def __init__(
        self,
        name: str,
        help: str = "",
        labelnames: Sequence[str] = (),
        *,
        max_series: int | None = None,
    ) -> None:
        self.name = name
        self.help = help
        self.labelnames = tuple(labelnames)
        self.max_series = max_series
        #: How many samples were folded into ``__other__`` by the budget.
        self.overflow = 0
        self._values: dict[Labels, float] = {}
        self._lock = threading.Lock()

    def _key(self, labels: dict[str, str]) -> Labels:
        if not self.labelnames:
            if labels:
                raise ValueError(f"{self.name}: unexpected labels {sorted(labels)}")
            return ()
        try:
            return tuple(str(labels[n]) for n in self.labelnames)
        except KeyError as exc:
            raise ValueError(f"{self.name}: missing label {exc.args[0]!r}") from exc

    def _reserve(self, key: Labels) -> Labels:
        """Fold a *new* series into ``__other__`` once the family is at budget.

        Cardinality is the classic way a metrics endpoint takes down a server:
        one unbounded label (a raw URL, a user id) and the process spends its
        life growing dictionaries. Bounding at write time keeps the hot path
        cheap and the damage visible: every fold increments ``overflow``, which
        :class:`~keel.obs.registry.MetricsRegistry` exports as
        ``keel_metrics_cardinality_overflow_total``.
        Must be called with the lock held.
        """
        limit = self.max_series
        if limit is None or key in self._values or len(self._values) < limit:
            return key
        self.overflow += 1
        return tuple(["__other__"] * len(self.labelnames))

    def samples(self) -> dict[Labels, float]:
        with self._lock:
            return dict(self._values)


class Counter(Metric):
    kind = "counter"

    def inc(self, amount: float = 1.0, **labels: str) -> None:
        key = self._key(labels)
        with self._lock:
            key = self._reserve(key)
            self._values[key] = self._values.get(key, 0.0) + amount

    def value(self, **labels: str) -> float:
        return self.samples().get(self._key(labels), 0.0)


class Gauge(Metric):
    kind = "gauge"

    def set(self, value: float, **labels: str) -> None:
        key = self._key(labels)
        with self._lock:
            key = self._reserve(key)
            self._values[key] = float(value)

    def inc(self, amount: float = 1.0, **labels: str) -> None:
        key = self._key(labels)
        with self._lock:
            key = self._reserve(key)
            self._values[key] = self._values.get(key, 0.0) + amount

    def dec(self, amount: float = 1.0, **labels: str) -> None:
        self.inc(-amount, **labels)

    def value(self, **labels: str) -> float:
        return self.samples().get(self._key(labels), 0.0)


class Histogram(Metric):
    kind = "histogram"
    __slots__ = ("buckets",)

    def __init__(
        self,
        name: str,
        help: str = "",
        labelnames: Sequence[str] = (),
        buckets: Sequence[float] | None = None,
        *,
        max_series: int | None = None,
    ) -> None:
        super().__init__(name, help, labelnames, max_series=max_series)
        self.buckets = tuple(buckets or DEFAULT_BUCKETS)
        self._values = {}  # key -> [count, sum, *cumulative_bucket_counts]

    def observe(self, value: float, **labels: str) -> None:
        key = self._key(labels)
        with self._lock:
            key = self._reserve(key)
            slot = self._values.get(key)
            if slot is None:
                slot = [0.0, 0.0] + [0.0] * len(self.buckets)
                self._values[key] = slot
            slot[0] += 1
            slot[1] += value
            for i, edge in enumerate(self.buckets):
                if value <= edge:
                    slot[2 + i] += 1

    def samples(self) -> dict[Labels, list[float]]:  # type: ignore[override]
        with self._lock:
            return {k: list(v) for k, v in self._values.items()}
