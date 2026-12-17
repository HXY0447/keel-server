"""The per-process metric registry and its export format.

The cardinality budget is the interesting part: when a family overflows, the
series an operator wanted is *absent* from the scrape, which is invisible by
construction. ``keel_metrics_cardinality_overflow_total`` is what makes it
visible, and it used to be documented but never registered.
"""

from __future__ import annotations

import unittest

from keel.obs.registry import CARDINALITY_OVERFLOW, MetricsRegistry
from keel.obs.snapshot import COUNTER, decode_snapshot, encode_snapshot


class CardinalityTests(unittest.TestCase):
    def test_overflow_folds_into_other_and_is_counted(self):
        registry = MetricsRegistry()
        counter = registry.counter("keel_test_total", "Test", ("who",))
        counter.max_series = 1
        counter.inc(who="first")
        counter.inc(who="second")  # over budget
        counter.inc(who="third")  # over budget

        snapshot = registry.export()
        self.assertEqual(snapshot.overflowed, 2)
        family = snapshot.families[CARDINALITY_OVERFLOW]
        self.assertEqual(family.kind, COUNTER)
        self.assertEqual(family.samples[()], 2.0)
        # The folded series really is gone from the family it belonged to.
        self.assertEqual(
            dict(snapshot.families["keel_test_total"].samples),
            {("first",): 1.0, ("__other__",): 2.0},
        )

    def test_the_counter_is_exported_even_when_nothing_overflowed(self):
        registry = MetricsRegistry()
        registry.counter("keel_test_total", "Test").inc()

        snapshot = registry.export()
        self.assertIn(CARDINALITY_OVERFLOW, snapshot.families)
        self.assertEqual(snapshot.families[CARDINALITY_OVERFLOW].samples[()], 0.0)

    def test_it_is_rendered_as_prometheus_text(self):
        registry = MetricsRegistry()
        counter = registry.counter("keel_test_total", "Test", ("who",))
        counter.max_series = 1
        counter.inc(who="a")
        counter.inc(who="b")

        text = registry.render_prometheus()
        self.assertIn(f"# TYPE {CARDINALITY_OVERFLOW} counter", text)
        self.assertIn(f"{CARDINALITY_OVERFLOW} 1", text)

    def test_the_counter_survives_a_round_trip_to_the_master(self):
        registry = MetricsRegistry()
        counter = registry.counter("keel_test_total", "Test", ("who",))
        counter.max_series = 1
        counter.inc(who="a")
        counter.inc(who="b")

        payload = encode_snapshot(registry.export())
        restored = decode_snapshot(payload)
        self.assertEqual(restored.families[CARDINALITY_OVERFLOW].samples[()], 1.0)
        self.assertEqual(restored.overflowed, 1)


class ExportTests(unittest.TestCase):
    def test_histogram_samples_are_copied_not_shared(self):
        registry = MetricsRegistry()
        hist = registry.histogram("keel_test_seconds", "Test", ("p",))
        hist.observe(0.001, p="/a")

        first = registry.export()
        row = first.families["keel_test_seconds"].samples[("/a",)]
        row[0] = 999.0  # mutating the export must not touch the registry
        second = registry.export()
        self.assertEqual(second.families["keel_test_seconds"].samples[("/a",)][0], 1.0)

    def test_every_family_carries_its_metadata(self):
        registry = MetricsRegistry()
        registry.gauge("keel_test_gauge", "A gauge").set(3)
        snapshot = registry.export()
        meta = snapshot.families["keel_test_gauge"].meta
        self.assertEqual(meta.kind, "gauge")
        self.assertEqual(meta.help, "A gauge")


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
