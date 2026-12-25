import math, pathlib, sys, unittest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import burn, metrics, report  # noqa: E402

PH = {"settle": (0, 10), "warmup": (10, 20), "steady": (20, 60), "event": (60, 80), "burst": (80, 90), "drain": (90, 120)}


def row(t, ms, op="query", result="success", slip=0.0):
    return {"op": op, "sched": t, "sent": t + slip / 1000, "end": t + ms / 1000, "result": result, "code": None if result == "success" else "bank-busy"}


def compute(**kw):
    a = dict(rows=[row(20 + i / 10, 10) for i in range(300)], probes=[(25, 0.5)], samples=[], jobs=[("vacuum", 65, 66)], ph=PH, drained=100, complete=True)
    a.update(kw)
    return metrics.compute(**a) or {}


class Metrics(unittest.TestCase):
    def test_steady_only_and_errors_infinite(self):
        rows = [row(15, 9999)] + [row(30, 10)] * 50 + [row(30, 1, result="error")] * 50
        self.assertEqual(compute(rows=rows).get("query_p99_steady_ms"), math.inf)
        self.assertAlmostEqual(compute(rows=rows).get("query_p50_steady_ms", 0), 10, places=2)
        self.assertEqual(compute(rows=rows).get("error_rate"), 50 / 101)

    def test_event_latency_needs_an_event(self):
        rows = [row(30, 10), row(66, 500)]
        self.assertAlmostEqual(compute(rows=rows).get("query_p95_event_ms", 0), 500, places=2)
        self.assertIn("query_p95_event_ms", compute(rows=rows, jobs=[]))
        self.assertIsNone(compute(rows=rows, jobs=[]).get("query_p95_event_ms", 1))

    def test_drain_needs_completeness_and_limit_is_infinite(self):
        self.assertEqual(compute().get("burst_drain_s"), 20)
        self.assertIsNone(compute(complete=False).get("burst_drain_s", 1))
        self.assertEqual(compute(drained=None).get("burst_drain_s"), math.inf)

    def test_probe_never_found_counts(self):
        self.assertEqual(compute(probes=[(25, 0.5), (30, math.inf)]).get("searchable_p95_ms"), math.inf)

    def test_slip(self):
        self.assertAlmostEqual(compute(rows=[row(30, 10, slip=25)] * 5).get("slip_p99_ms", 0), 25, places=2)

    def test_resources_run_from_load_start_to_drained(self):
        s = [{"t": t, "cpu": t * 2.0, "written": t * 100, "rss": t, "db-wal": 5} for t in range(0, 120)]
        self.assertAlmostEqual(compute(samples=s).get("cpu_s", 0), 180)
        self.assertAlmostEqual(compute(samples=s).get("bytes_written", 0), 9000)


class Calibration(unittest.TestCase):
    def test_moves_towards_target(self):
        self.assertGreater(burn.next_duty(.5, 40, 60) or 0, .5)
        self.assertLess(burn.next_duty(.5, 80, 60) or 1, .5)

    def test_server_alone_above_target_raises(self):
        with self.assertRaises(ValueError):
            burn.next_duty(0.0, 75, 60)

    def test_target_out_of_reach_raises(self):
        with self.assertRaises(ValueError):
            burn.next_duty(1.0, 50, 60)


class Report(unittest.TestCase):
    def test_only_valid_core_runs_count(self):
        r = lambda arm, v, **k: {"id": str(v), "arm": arm, "kind": "core", "valid": True, "metrics": {"x": v}, **k}
        runs = [r(2, 1), r(2, 2, valid=False), r(2, 3), r(2, 4, kind="sweep"), r(3, 5)]
        self.assertEqual(report.values(runs, 2, "x"), [1, 3])
        self.assertEqual(report.values(runs, 2, "x", {"3"}), [1])


if __name__ == "__main__":
    unittest.main()
