"""Multi-process aggregation: the counter must survive a worker restart.

The acceptance criterion for M3 lives in this file: kill a worker, let its
replacement start from zero, and the exported counter must not go backwards.
"""

from __future__ import annotations

import unittest

from keel.obs.snapshot import (
    COUNTER,
    GAUGE,
    HISTOGRAM,
    Family,
    MetricMeta,
    Snapshot,
    decode_snapshot,
    encode_snapshot,
    render_prometheus,
)
from keel.supervisor.metrics_hub import MetricHub


def _counter_snapshot(name: str, value: float, **labels) -> Snapshot:
    meta = MetricMeta(name, COUNTER, "help", tuple(labels))
    return Snapshot({name: Family(meta, {tuple(labels.values()): value})})


def _value(rendered: str, name: str, **labels) -> float:
    """Extract one sample value from Prometheus text (no parser competition)."""
    suffix = ""
    if labels:
        suffix = "{" + ",".join(f'{k}="{v}"' for k, v in labels.items()) + "}"
    needle = f"{name}{suffix} "
    for line in rendered.splitlines():
        if line.startswith(needle):
            return float(line[len(needle) :])
    raise AssertionError(f"{needle!r} not found in:\n{rendered}")


class SnapshotCodecTests(unittest.TestCase):
    def test_round_trip_preserves_every_shape(self):
        snapshot = Snapshot(
            {
                "c": Family(MetricMeta("c", COUNTER, "h", ("a",)), {("x",): 3.0}),
                "g": Family(MetricMeta("g", GAUGE), {(): 1.5}),
                "h": Family(
                    MetricMeta("h", HISTOGRAM, "h", ("a",), (0.1, 0.5)),
                    {("y",): [2.0, 0.7, 1.0, 2.0]},
                ),
            }
        )
        again = decode_snapshot(encode_snapshot(snapshot))
        self.assertEqual(again.families["c"].samples, {("x",): 3.0})
        self.assertEqual(again.families["g"].samples, {(): 1.5})
        self.assertEqual(again.families["h"].samples, {("y",): [2.0, 0.7, 1.0, 2.0]})
        self.assertEqual(again.families["h"].meta.buckets, (0.1, 0.5))

    def test_render_histogram_expands_buckets(self):
        snapshot = Snapshot(
            {
                "h": Family(
                    MetricMeta("h", HISTOGRAM, "", (), (0.1, 0.5)),
                    {(): [2.0, 0.7, 1.0, 2.0]},
                )
            }
        )
        text = render_prometheus(snapshot)
        self.assertIn('h_bucket{le="0.1"} 1', text)
        self.assertIn('h_bucket{le="0.5"} 2', text)
        self.assertIn('h_bucket{le="+Inf"} 2', text)
        self.assertIn("h_sum 0.7", text)
        self.assertIn("h_count 2", text)


class HubTests(unittest.TestCase):
    def test_truncated_scrape_preserves_cumulative_totals_until_recovery(self):
        hub = MetricHub()
        first = _counter_snapshot("r", 10.0)
        first.families["g"] = Family(MetricMeta("g", GAUGE), {(): 3.0})
        first.families["h"] = Family(MetricMeta("h", HISTOGRAM), {(): [2, 0.4]})
        hub.update(1, first, now=0)
        hub.update(2, _counter_snapshot("r", 3.0), now=0)
        hub.update(1, Snapshot(truncated=True), now=1)
        text = hub.render(now=1, max_age=10)
        self.assertEqual(_value(text, "keel_metrics_partial"), 1)
        self.assertEqual(_value(text, "r"), 13)
        self.assertEqual(_value(text, "h_count"), 2)
        self.assertNotIn("\ng 3", text)
        hub.update(1, _counter_snapshot("r", 15.0), now=2)
        text = hub.render(now=2, max_age=10)
        self.assertEqual(_value(text, "keel_metrics_partial"), 0)
        self.assertEqual(_value(text, "r"), 18)

    def test_missing_first_snapshot_is_partial(self):
        hub = MetricHub()
        hub.update(1, _counter_snapshot("r", 1.0), now=0)
        text = hub.render(now=1, max_age=10, expected_workers={1, 2})
        self.assertEqual(_value(text, "keel_metrics_partial"), 1)

    def test_counters_sum_across_workers(self):
        hub = MetricHub()
        hub.update(1, _counter_snapshot("r", 5.0, m="GET"), now=0.0)
        hub.update(2, _counter_snapshot("r", 7.0, m="GET"), now=0.0)
        text = hub.render(now=0.0, max_age=10)
        self.assertEqual(_value(text, "r", m="GET"), 12.0)

    def test_counter_survives_a_restart(self):
        """The acceptance test: a worker dies and its replacement starts at 0."""
        hub = MetricHub()
        hub.update(1, _counter_snapshot("r", 10.0, m="GET"), now=0.0)
        before = _value(hub.render(now=0.0, max_age=10), "r", m="GET")
        self.assertEqual(before, 10.0)

        # worker 1 exits; wid 3 is its replacement and starts from zero
        hub.retire(1)
        hub.update(3, _counter_snapshot("r", 0.0, m="GET"), now=1.0)
        after = _value(hub.render(now=1.0, max_age=10), "r", m="GET")
        self.assertEqual(after, 10.0, "the counter went backwards across a restart")

        hub.update(3, _counter_snapshot("r", 4.0, m="GET"), now=2.0)
        grown = _value(hub.render(now=2.0, max_age=10), "r", m="GET")
        self.assertEqual(grown, 14.0)

    def test_repeated_restarts_keep_accumulating(self):
        hub = MetricHub()
        wid = 1
        expected = 0.0
        for generation in range(4):
            hub.update(wid, _counter_snapshot("r", 5.0, m="GET"), now=float(generation))
            expected += 5.0
            hub.retire(wid)
            wid += 2
        hub.update(wid, _counter_snapshot("r", 1.0, m="GET"), now=10.0)
        text = hub.render(now=10.0, max_age=100)
        self.assertEqual(_value(text, "r", m="GET"), expected + 1.0)

    def test_gauges_of_dead_workers_are_not_retired(self):
        hub = MetricHub()
        gauge = Snapshot(
            {"g": Family(MetricMeta("g", GAUGE), {(): 3.0})}
        )
        hub.update(1, gauge, now=0.0)
        hub.retire(1)
        hub.update(2, Snapshot({"g": Family(MetricMeta("g", GAUGE), {(): 2.0})}), now=1.0)
        text = hub.render(now=1.0, max_age=10)
        self.assertEqual(_value(text, "g"), 2.0)

    def test_histograms_are_folded_bucket_by_bucket(self):
        def hist(count, total):
            return Snapshot(
                {
                    "h": Family(
                        MetricMeta("h", HISTOGRAM, "", (), (0.1, 0.5)),
                        {(): [count, total, count, count]},
                    )
                }
            )

        hub = MetricHub()
        hub.update(1, hist(2, 0.4), now=0.0)
        hub.update(2, hist(3, 1.2), now=0.0)
        text = hub.render(now=0.0, max_age=10)
        self.assertIn('h_count 5', text)
        self.assertIn('h_sum 1.6', text)
        self.assertIn('h_bucket{le="0.1"} 5', text)

        hub.retire(1)
        hub.update(3, hist(1, 0.2), now=1.0)
        text = hub.render(now=1.0, max_age=10)
        self.assertIn("h_count 6", text)

    def test_stale_worker_marks_the_scrape_partial(self):
        hub = MetricHub()
        hub.update(1, _counter_snapshot("r", 1.0, m="GET"), now=0.0)
        text = hub.render(now=100.0, max_age=10)
        self.assertEqual(_value(text, "keel_metrics_partial"), 1.0)
        self.assertEqual(_value(text, "keel_metrics_snapshot_age_seconds", worker="1"), 100.0)

        hub.update(1, _counter_snapshot("r", 1.0, m="GET"), now=100.0)
        text = hub.render(now=100.0, max_age=10)
        self.assertEqual(_value(text, "keel_metrics_partial"), 0.0)

    def test_family_stays_visible_with_zero_series(self):
        hub = MetricHub()
        hub.update(1, _counter_snapshot("r", 1.0), now=0.0)
        hub.retire(1)
        text = hub.render(now=1.0, max_age=10)
        self.assertIn("# TYPE r counter", text)
        self.assertEqual(_value(text, "r"), 1.0)


class CardinalityTests(unittest.TestCase):
    def test_series_budget_folds_into_other(self):
        from keel.obs.registry import MetricsRegistry

        registry = MetricsRegistry(max_series=3)
        counter = registry.counter("hits", "", ("path",))
        for index in range(10):
            counter.inc(path=f"/p{index}")
        exported = registry.export()
        samples = exported.families["hits"].samples
        # ``max_series`` bounds *distinct* label sets; the overflow bucket is
        # one extra series on top, so the family cannot grow past budget + 1.
        self.assertEqual(len(samples), 4)
        self.assertEqual(len([k for k in samples if k != ("__other__",)]), 3)
        self.assertEqual(samples[("__other__",)], 7.0)
        self.assertEqual(exported.overflowed, 7)

    def test_no_budget_means_no_limit(self):
        from keel.obs.registry import MetricsRegistry

        registry = MetricsRegistry(max_series=None)
        counter = registry.counter("hits", "", ("path",))
        for index in range(50):
            counter.inc(path=f"/p{index}")
        self.assertEqual(len(registry.export().families["hits"].samples), 50)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
