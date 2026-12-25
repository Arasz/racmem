import math, pathlib, sys, unittest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import metrics, order, report, stats  # noqa: E402
from test_results import PH, compute, row  # noqa: E402

INF = math.inf


class NoiseFloor(unittest.TestCase):
    def v(self, floor, new=(70, 71, 72)):
        return stats.verdict([100, 101, 102], list(new), .15, 10, floor=floor)["outcome"]

    def test_counts_only_above_the_a_a_difference(self):
        self.assertEqual(self.v([99, 101, 103]), "better")
        self.assertEqual(self.v([139, 140, 141]), "within noise")       # A/A 39, effect 30
        self.assertEqual(self.v([130.9, 131, 131.1]), "within noise")   # equal is not above

    def test_needs_three_a1_runs(self):
        self.assertEqual(self.v([100, 100]), "insufficient")

    def test_infinite_floor(self):
        self.assertEqual(self.v([INF] * 3), "within noise")


class Outside(unittest.TestCase):
    def test_flags_only_runs_far_from_the_median(self):
        r = [{"id": str(i), "kind": "core", "valid": True, "metrics": {"outside_cpu_mean": v}} for i, v in enumerate((10, 12, 11, 35))]
        self.assertEqual(report.outside_flags(r, 10), {"3"})
        self.assertEqual(report.outside_flags(r, 30), set())

    def test_unmeasured_run_is_flagged(self):
        r = [{"id": "a", "kind": "core", "valid": True, "metrics": {"outside_cpu_mean": 5}}, {"id": "b", "kind": "core", "valid": True, "metrics": {}}]
        self.assertEqual(report.outside_flags(r, 10), {"b"})


class Vacuum(unittest.TestCase):
    def test_duration_count_and_latency_effect(self):
        rows = [row(30 + i / 10, 10) for i in range(50)] + [row(64.9, 400), row(65.5, 300), row(66, 800, op="add")]
        m = compute(rows=rows, jobs=[("vacuum", 65, 67)])
        self.assertEqual((m.get("vacuum_count"), m.get("vacuum_ms")), (1, 2000))
        self.assertAlmostEqual(m["query_max_vacuum_ms"], 400, places=2)      # started before, still open at the start
        self.assertAlmostEqual(m["write_max_vacuum_ms"], 800, places=2)
        self.assertAlmostEqual(m["vacuum_query_effect_ms"], 390, places=2)

    def test_no_vacuum_is_no_value(self):
        m = compute(jobs=[])
        self.assertEqual(m.get("vacuum_count"), 0)
        self.assertIsNone(m.get("query_max_vacuum_ms", 1))

    def test_due_times_hourly(self):
        self.assertEqual(metrics.vacuum_due(930, 1680, 3600), [930])
        self.assertEqual(metrics.vacuum_due(930, 4800, 3600), [930, 4530])


class Exhausted(unittest.TestCase):
    def test_lenient_skips_a_step_that_keeps_failing(self):
        plan = [{"id": "a"}, {"id": "b"}]
        self.assertEqual(order.remaining(plan, {"a": [False] * 3}, 3, strict=False), [{"id": "b"}])


if __name__ == "__main__":
    unittest.main()
