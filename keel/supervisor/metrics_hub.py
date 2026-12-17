"""Multi-process metric aggregation (the master's view).

The problem this file solves is the one that makes naive multi-process counters
wrong: worker 3 restarts, its ``requests_total`` starts at 0, the scraped value
drops, and every ``rate()`` derived from it spikes. Prometheus has no way to
know a restart happened.

The fix is *retired accumulation*. A worker's counters are absolute values, so
the exported total is::

    retired[(name, labels)] + sum(live[wid][(name, labels)])

When a worker leaves - cleanly, or because it died - its last known snapshot is
folded into ``retired`` and dropped from ``live``. The total is continuous
across the boundary: before the exit it came from ``live``, after it comes from
``retired``, and the value is the same.

Two things must *not* be retired:

* gauges - "in-flight requests" of a dead worker is a lie, not a legacy;
* the age of a snapshot - that is regenerated per scrape.

Histograms are folded bucket by bucket (they are cumulative, so addition is
meaningful); quantiles are never stored.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from keel.obs.snapshot import COUNTER, GAUGE, HISTOGRAM, Family, MetricMeta, Snapshot

__all__ = ["MetricHub"]


@dataclass(slots=True)
class _Live:
    snapshot: Snapshot
    collected_at: float


class MetricHub:
    def __init__(self) -> None:
        self._live: dict[int, _Live] = {}
        #: Counter/histogram totals of workers that are gone, per (family, labels).
        self._retired_counters: dict[tuple[str, tuple[str, ...]], float] = {}
        self._retired_histograms: dict[tuple[str, tuple[str, ...]], list[float]] = {}
        self._meta: dict[str, MetricMeta] = {}
        self._collect_id = 0

    # ---- ingest --------------------------------------------------------
    def update(self, wid: int, snapshot: Snapshot, now: float) -> None:
        if snapshot.truncated and wid in self._live:
            # A missing cumulative family has not reset to zero. Keep its
            # last sample until the next complete report or retirement.
            snapshot = snapshot.copy()
            for name, family in self._live[wid].snapshot.families.items():
                if family.kind != GAUGE and name not in snapshot.families:
                    snapshot.families[name] = family
        self._live[wid] = _Live(snapshot, now)
        self._remember_meta(snapshot)

    def retire(self, wid: int) -> None:
        """Fold a departed worker's totals into the retired pool."""
        live = self._live.pop(wid, None)
        if live is None:
            return
        for family in live.snapshot.families.values():
            if family.kind == GAUGE:
                continue
            for labels, value in family.samples.items():
                key = (family.name, labels)
                if family.kind == HISTOGRAM:
                    bucket = self._retired_histograms.get(key)
                    if bucket is None:
                        self._retired_histograms[key] = list(value)
                    else:
                        for index, item in enumerate(value):
                            bucket[index] = bucket[index] + item
                else:
                    self._retired_counters[key] = (
                        self._retired_counters.get(key, 0.0) + value
                    )

    def drop(self, wid: int) -> None:
        """Forget a worker without retiring it (used only in tests/diagnostics)."""
        self._live.pop(wid, None)

    def _remember_meta(self, snapshot: Snapshot) -> None:
        for name, family in snapshot.families.items():
            self._meta.setdefault(name, family.meta)

    # ---- collection bookkeeping ----------------------------------------
    def next_collect_id(self) -> int:
        self._collect_id = (self._collect_id + 1) & 0x7FFFFFFF
        return self._collect_id

    def ages(self, now: float) -> dict[int, float]:
        return {wid: now - live.collected_at for wid, live in self._live.items()}

    def stale(self, now: float, max_age: float) -> Iterable[int]:
        for wid, live in self._live.items():
            if now - live.collected_at > max_age:
                yield wid

    # ---- merge ---------------------------------------------------------
    def merged(self, *, now: float | None = None) -> Snapshot:
        """Fold retired totals and live snapshots into one exportable view."""
        out = Snapshot()
        # Families are keyed by name; a family seen by any worker is exported
        # even if it has no current series (so a counter that is momentarily
        # zero does not make the metric disappear from the scrape).
        for name, meta in self._meta.items():
            out.families[name] = Family(meta, {})

        for key, value in self._retired_counters.items():
            name, labels = key
            family = out.families.get(name)
            if family is None:  # pragma: no cover - meta always seen first
                continue
            family.samples[labels] = family.samples.get(labels, 0.0) + value

        for key, row in self._retired_histograms.items():
            name, labels = key
            family = out.families.get(name)
            if family is None:  # pragma: no cover
                continue
            family.samples[labels] = list(row)

        for live in self._live.values():
            for family in live.snapshot.families.values():
                target = out.families.get(family.name)
                if target is None:  # pragma: no cover - defensive
                    out.families[family.name] = target = Family(family.meta, {})
                for labels, value in family.samples.items():
                    if family.kind == HISTOGRAM:
                        existing = target.samples.get(labels)
                        if existing is None:
                            target.samples[labels] = list(value)
                        else:
                            for index, item in enumerate(value):
                                existing[index] = existing[index] + item
                    elif family.kind == GAUGE:
                        # Gauges are per-worker state; summing them across
                        # workers is meaningful ("total in flight"), so add.
                        target.samples[labels] = (
                            target.samples.get(labels, 0.0) + value
                        )
                    else:
                        target.samples[labels] = (
                            target.samples.get(labels, 0.0) + value
                        )

        return out

    def render(
        self, *, now: float, max_age: float, extra: Snapshot | None = None,
        expected_workers: Iterable[int] = (),
    ) -> str:
        """Prometheus text for everything known at ``now``."""
        from keel.obs.snapshot import render_prometheus

        snapshot = self.merged(now=now)
        if extra is not None:
            _absorb(snapshot, extra)

        partial = any(wid not in self._live for wid in expected_workers) or any(
            live.snapshot.truncated for live in self._live.values()
        )
        ages = self.ages(now)
        age_family = Family(
            MetricMeta(
                "keel_metrics_snapshot_age_seconds",
                GAUGE,
                "Age of the last snapshot received from a worker",
                ("worker",),
            ),
            {(str(wid),): age for wid, age in ages.items()},
        )
        snapshot.families[age_family.name] = age_family
        for age in ages.values():
            if age > max_age:
                partial = 1
        snapshot.families["keel_metrics_partial"] = Family(
            MetricMeta(
                "keel_metrics_partial",
                GAUGE,
                "1 when worker metrics are missing, truncated or stale",
            ),
            {(): float(partial)},
        )
        return render_prometheus(snapshot)

    # ---- introspection -------------------------------------------------
    @property
    def workers(self) -> list[int]:
        return sorted(self._live)

    @property
    def retired_series(self) -> int:
        return len(self._retired_counters) + len(self._retired_histograms)


def _absorb(target: Snapshot, extra: Snapshot) -> None:
    for family in extra.families.values():
        existing = target.families.get(family.name)
        if existing is None:
            target.families[family.name] = family.copy()
            continue
        for labels, value in family.samples.items():
            existing.samples[labels] = value
