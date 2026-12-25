"""Orchestration with a fake run: ramp, freeze, resume, give-up, report. No server."""
import json, math, pathlib, sys, tempfile, unittest
from unittest import mock
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import arms, campaign  # noqa: E402
from params import Params  # noqa: E402


def fake(calls, invalid=()):
    def execute(p, arm, kind, folder, duty, run_id, **_):
        calls.append((run_id, arm, p.query_rate, p.edit_rate, p.burst_files, duty))
        q, e = p.query_rate, p.edit_rate
        m = {"query_p50_steady_ms": 40, "query_p95_steady_ms": 100 * q + 50 * e, "query_p99_steady_ms": 3000, "error_rate": 0, "slip_p99_ms": 2, "burst_drain_s": 75, "outside_cpu_mean": 5}
        r = {"id": run_id, "arm": arm, "kind": kind, "valid": run_id not in invalid, "problems": [], "hard_failures": [], "metrics": m, "server_metrics": {}, "steady_pending": [0, 0],
             "params": p.dict(), "start": len(calls)}
        folder.mkdir(parents=True)
        (folder / "result.json").write_text(json.dumps(r))
        return r
    return execute


class Campaign(unittest.TestCase):
    def go(self, work, calls, p=Params(cooldown=0), invalid=()):
        home = work / "golden"
        home.mkdir(exist_ok=True)
        (home / "golden.json").write_text('{"files": 20000}')
        with mock.patch.object(arms, "WORK", work), mock.patch("arms.check_install"), mock.patch("gate.passed", return_value=True), mock.patch("golden.ensure"), \
                mock.patch("golden.home", return_value=home), mock.patch("run.execute", fake(calls, invalid)), mock.patch("campaign.log"):
            return campaign.execute(p, "t")

    def test_whole_campaign_then_resume(self):
        with tempfile.TemporaryDirectory() as d:
            work, calls = pathlib.Path(d), []
            text = self.go(work, calls).read_text()
            core = [c for c in calls if c[0].startswith("core")]
            self.assertEqual([c[1] for c in core], [1, 2, 3, 2, 3, 1, 3, 1, 2])
            self.assertEqual(len({c[2:] for c in core}), 1)                 # same load and duty for all arms
            self.assertEqual(core[0][2:], (3.0, 4.8, 960, 0.6))             # p95 rule: 60% of 5/s and of 8/s, 240 s burst
            self.assertIn("Verdict: arm 3 against arm 2", text)
            again = []
            self.go(work, again)
            self.assertEqual(again, [])
            f = next((work / "campaigns/t/runs").glob("core-r2-a3-t1/result.json"))
            f.unlink()                                                      # interrupted run
            self.go(work, again)
            self.assertEqual([c[0] for c in again], ["core-r2-a3"])
            with self.assertRaises(RuntimeError):
                self.go(work, again, Params(cooldown=0, bg_cpu=50))

    def test_step_that_keeps_failing_is_given_up_after_three(self):
        with tempfile.TemporaryDirectory() as d:
            calls = []
            self.go(pathlib.Path(d), calls, invalid=("core-r1-a2",))
            self.assertEqual(sum(c[0] == "core-r1-a2" for c in calls), 3)
            self.assertEqual(sum(c[0].startswith("core") for c in calls), 11)


if __name__ == "__main__":
    unittest.main()
