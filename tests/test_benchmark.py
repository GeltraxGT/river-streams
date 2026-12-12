"""Tests for bench.benchmark (Slice B).

Small deterministic runs: River's peak queue stays within the credit
window while the naive unbounded queue grows far past it, degradation
drops are counted, and the results schema is stable.
"""

import unittest

from bench import benchmark


class TestSimulationPrimitives(unittest.TestCase):
    def test_credit_window_never_negative(self):
        window = benchmark.CreditWindow(2)
        self.assertTrue(window.try_consume())
        self.assertTrue(window.try_consume())
        self.assertFalse(window.try_consume())
        self.assertEqual(window.available, 0)
        window.grant(1)
        self.assertTrue(window.try_consume())
        self.assertEqual(window.available, 0)

    def test_degradation_ladder_steps_and_clamps(self):
        controller = benchmark.DegradationController()
        self.assertEqual(controller.level, 0)
        self.assertEqual(controller.divisor, 1)
        # Queue above 75% of capacity: one step down per observation.
        controller.observe(90, 100)
        self.assertEqual(controller.level, 1)
        self.assertEqual(controller.divisor, 2)
        controller.observe(90, 100)
        controller.observe(90, 100)
        self.assertEqual(controller.level, 3)
        self.assertEqual(controller.divisor, 8)
        controller.observe(90, 100)  # clamped at worst level
        self.assertEqual(controller.level, 3)
        # Queue below 25%: steps back up, one per observation.
        controller.observe(10, 100)
        self.assertEqual(controller.level, 2)
        # Between thresholds: no change (hysteresis).
        controller.observe(50, 100)
        self.assertEqual(controller.level, 2)

    def test_should_send_sampling(self):
        controller = benchmark.DegradationController()
        controller.level = 2  # divisor 4
        sent = [seq for seq in range(12) if controller.should_send(seq)]
        self.assertEqual(sent, [0, 4, 8])


class TestWorkloads(unittest.TestCase):
    def test_river_peak_queue_bounded_naive_grows_larger(self):
        for workload in ("slow_consumer", "burst"):
            with self.subTest(workload=workload):
                naive = benchmark.simulate(workload, "naive", ticks=300)
                river = benchmark.simulate(workload, "river", ticks=300)
                # River queue can never exceed the credit window.
                self.assertLessEqual(
                    river["peak_queue_frames"], benchmark.CREDIT_WINDOW)
                self.assertLessEqual(
                    river["peak_queue_bytes"],
                    benchmark.CREDIT_WINDOW * benchmark.PAYLOAD_BYTES)
                # Naive unbounded queue grows well past that bound.
                self.assertGreater(
                    naive["peak_queue_frames"], river["peak_queue_frames"])
                self.assertGreater(
                    naive["peak_queue_bytes"], river["peak_queue_bytes"])

    def test_degradation_drops_are_counted(self):
        river = benchmark.simulate("slow_consumer", "river", ticks=300)
        self.assertGreater(river["dropped_degraded"], 0)
        self.assertEqual(
            river["dropped_total"],
            river["dropped_degraded"] + river["dropped_credit_blocked"])
        naive = benchmark.simulate("slow_consumer", "naive", ticks=300)
        self.assertEqual(naive["dropped_total"], 0)

    def test_frame_accounting_identity(self):
        for workload in ("slow_consumer", "burst"):
            for strategy in ("naive", "river"):
                with self.subTest(workload=workload, strategy=strategy):
                    r = benchmark.simulate(workload, strategy, ticks=300)
                    self.assertEqual(
                        r["produced"],
                        r["delivered"] + r["dropped_total"]
                        + r["queued_at_end"])

    def test_river_latency_below_naive_under_overload(self):
        naive = benchmark.simulate("slow_consumer", "naive", ticks=300)
        river = benchmark.simulate("slow_consumer", "river", ticks=300)
        self.assertLess(
            river["latency_ticks"]["p95"], naive["latency_ticks"]["p95"])

    def test_deterministic(self):
        first = benchmark.simulate("burst", "river", ticks=300)
        second = benchmark.simulate("burst", "river", ticks=300)
        self.assertEqual(first, second)

    def test_unknown_workload_or_strategy_rejected(self):
        with self.assertRaises(ValueError):
            benchmark.simulate("nope", "river", ticks=10)
        with self.assertRaises(ValueError):
            benchmark.simulate("burst", "nope", ticks=10)


class TestResultsSchema(unittest.TestCase):
    def test_run_all_schema(self):
        results = benchmark.run_all(ticks=300)
        self.assertEqual(results["schema_version"], 1)
        self.assertIn("simulated ticks", results["simulation"]["latency_unit"])
        self.assertEqual(
            results["simulation"]["credit_window_frames"],
            benchmark.CREDIT_WINDOW)
        self.assertEqual(
            set(results["workloads"]), {"slow_consumer", "burst"})
        metric_keys = {
            "strategy", "ticks", "produced", "delivered",
            "dropped_degraded", "dropped_credit_blocked", "dropped_total",
            "queued_at_end", "peak_queue_frames", "peak_queue_bytes",
            "peak_queue_wire_bytes", "latency_ticks",
        }
        for workload in results["workloads"].values():
            self.assertEqual(set(workload["results"]), {"naive", "river"})
            for result in workload["results"].values():
                self.assertEqual(set(result), metric_keys)
                self.assertEqual(
                    set(result["latency_ticks"]), {"p50", "p95", "max"})
                self.assertLessEqual(
                    result["latency_ticks"]["p50"],
                    result["latency_ticks"]["p95"])
                self.assertLessEqual(
                    result["latency_ticks"]["p95"],
                    result["latency_ticks"]["max"])


if __name__ == "__main__":
    unittest.main()
