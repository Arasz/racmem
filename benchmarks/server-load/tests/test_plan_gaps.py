import math, pathlib, sys, unittest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import burn, capacity, corpus  # noqa: E402

def step(rate, p50, p95, p99, err=0):
    return {"rate": rate, "p50_ms": p50, "p95_ms": p95, "p99_ms": p99, "error_rate": err, "pending": [0, 0]}


class RampFallback(unittest.TestCase):
    def test_plan_rule_is_used_when_the_lowest_step_meets_it(self):
        self.assertEqual(capacity.percentile_for(step(5, 10, 20, 900)), 99)

    def test_falls_back_to_the_strictest_percentile_that_passes(self):
        self.assertEqual(capacity.percentile_for(step(5, 43, 512, 2388)), 95)
        self.assertEqual(capacity.percentile_for(step(5, 43, 1243, 4515)), 50)

    def test_no_fallback_for_errors_or_collapse(self):
        with self.assertRaises(ValueError):
            capacity.percentile_for(step(5, 43, 512, 2388, err=.01))
        with self.assertRaises(ValueError):
            capacity.percentile_for(step(5, 3000, math.inf, math.inf))

    def test_capacity_uses_it(self):
        s = [step(5, 40, 500, 2388), step(10, 44, 1243, 4515)]
        self.assertEqual(capacity.capacity(s, 95)["capacity"], 5)
        self.assertEqual(capacity.capacity(s, 50)["bounded"], False)


class Periods(unittest.TestCase):
    def test_late_wakeups_do_not_stretch_the_period(self):
        self.assertAlmostEqual(burn.next_start(10.0, 10.104), 10.1)

    def test_no_catch_up_after_a_long_stall(self):
        self.assertAlmostEqual(burn.next_start(10.0, 10.5), 10.5)


class Spin(unittest.TestCase):
    def test_late_wakeup_does_not_shorten_the_work(self):
        self.assertAlmostEqual(burn.spin_end(10.0, 10.01, .6), 10.07)

    def test_never_longer_than_the_period(self):
        self.assertAlmostEqual(burn.spin_end(10.0, 10.06, .6), 10.1)


class TopUp(unittest.TestCase):
    def test_files_still_needed(self):
        self.assertEqual(corpus.missing_files(600, 610, 50, 1000), 0)
        self.assertEqual(corpus.missing_files(600, 580, 50, 1000), 0)          # within 5%
        self.assertEqual(corpus.missing_files(600, 300, 50, 1000), 1200)       # 250 MB for 1000 files, 300 MB missing


if __name__ == "__main__":
    unittest.main()
