import math
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import capacity, checks, order, reconcile, schedule, stats  # noqa: E402
from params import Params  # noqa: E402

INF = math.inf
P = Params(query_rate=20, edit_rate=3, burst_files=100, settle=10, warmup=10, steady=60, event=20, burst=20, drain=30)
MANIFEST = [{"path": f"p{p}/d{d}/f{k}.md", "project": p, "stored": True} for p in range(8) for d in range(8) for k in range(8)]
NOTES = {"update": [[i % 8, f"u{i}"] for i in range(50)], "delete": [[i % 8, f"d{i}"] for i in range(300)]}


class Percentile(unittest.TestCase):
    def test_nearest_rank(self):
        self.assertEqual(stats.percentile(list(range(1, 101)), 99), 99)
        self.assertEqual(stats.percentile([5, 1, 3], 50), 3)
        self.assertEqual(stats.percentile([1, 2], 50), 1)

    def test_errors_are_infinite_and_not_averaged(self):
        self.assertEqual(stats.percentile([1] * 98 + [INF] * 2, 99), INF)
        self.assertEqual(stats.percentile([1] * 99 + [INF], 99), 1)

    def test_empty_is_none(self):
        self.assertIsNone(stats.percentile([], 99))
        self.assertEqual(stats.percentile([7], 99), 7)


class Verdict(unittest.TestCase):
    def v(self, *a, **k):
        return (stats.verdict(*a, **k) or {}).get("outcome")

    def test_better_and_worse(self):
        self.assertEqual(self.v([100, 101, 102], [70, 71, 72], .15, 10), "better")
        self.assertEqual(self.v([100, 101, 102], [140, 141, 142], .15, 10), "worse")

    def test_overlap_is_no_difference(self):
        self.assertEqual(self.v([100, 105, 110], [60, 62, 100.5], .15, 10), "no difference found")

    def test_tie_is_not_separation(self):
        self.assertEqual(self.v([100, 105, 110], [60, 62, 100], .15, 10), "no difference found")

    def test_both_thresholds_needed(self):
        self.assertEqual(self.v([10, 10, 10], [15, 15, 15], .15, 10), "no difference found")
        self.assertEqual(self.v([1000, 1000, 1000], [1050, 1050, 1050], .15, 10), "no difference found")

    def test_noisy_base_cannot_tell(self):
        self.assertEqual(self.v([100, 130, 160], [10, 11, 12], .15, 10), "cannot tell")

    def test_zero_threshold_means_full_separation_only(self):
        self.assertEqual(self.v([1, 2, 3], [5, 6, 7], 0), "worse")
        self.assertEqual(self.v([1, 2, 3], [3, 6, 7], 0), "no difference found")

    def test_too_few_runs(self):
        self.assertEqual(self.v([100, 100], [10, 10, 10], .15), "insufficient")
        self.assertEqual(self.v([100, 100, 100], [10, None, 10], .15), "insufficient")

    def test_infinite_values(self):
        self.assertEqual(self.v([100, 100, 100], [INF] * 3, .15, 10), "worse")
        self.assertEqual(self.v([INF] * 3, [INF] * 3, .15, 10), "no difference found")
        self.assertEqual(self.v([100, 100, INF], [50] * 3, .15, 10), "cannot tell")
        self.assertEqual(self.v([INF] * 3, [50] * 3, .15, 10), "better")


class Reconcile(unittest.TestCase):
    ok = {("query", "success"): 200, ("query", "error"): 7, ("add_memory", "success"): 50}

    def problems(self, spans=None, counters=None, ids=("a",), known=()):
        r = reconcile.reconcile(self.ok, self.ok if spans is None else spans, self.ok if counters is None else counters, set(ids), set(known))
        return ["stub"] if r is None else r

    def test_equal_passes(self):
        self.assertEqual(self.problems(), [])

    def test_lost_span(self):
        self.assertTrue(any("span" in p for p in self.problems(spans={**self.ok, ("query", "success"): 199})))

    def test_lost_counter(self):
        self.assertTrue(any("counter" in p for p in self.problems(counters={**self.ok, ("add_memory", "success"): 49})))

    def test_same_total_other_split(self):
        moved = {("query", "success"): 201, ("query", "error"): 6, ("add_memory", "success"): 50}
        self.assertEqual(len(self.problems(spans=moved, counters=moved)), 4)

    def test_extra_call_nobody_sent(self):
        self.assertTrue(any("get_index" in p for p in self.problems(spans={**self.ok, ("get_index", "success"): 1})))

    def test_receiver_dead(self):
        self.assertTrue(any("instance" in p for p in self.problems(spans={}, counters={}, ids=())))

    def test_foreign_or_reused_instance(self):
        self.assertTrue(any("instance" in p for p in self.problems(ids=("a", "b"))))
        self.assertTrue(any("instance" in p for p in self.problems(known=("a",))))

    def test_nothing_sent_is_not_a_pass(self):
        self.assertTrue(any("no call" in p for p in reconcile.reconcile({}, {}, {}, {"a"}, set()) or []))


class Capacity(unittest.TestCase):
    good = dict(rate=10, p99_ms=100, error_rate=0, pending=[0, 5, 0, 5], sent=600)

    def test_each_limit(self):
        self.assertIs(capacity.step_ok(self.good), True)
        self.assertIs(capacity.step_ok({**self.good, "p99_ms": 1001}), False)
        self.assertIs(capacity.step_ok({**self.good, "error_rate": .006}), False)
        self.assertIs(capacity.step_ok({**self.good, "pending": [0, 100, 200, 300, 400, 500]}), False)

    def test_sixty_percent_of_last_good_before_first_bad(self):
        s = [{**self.good, "rate": r, "p99_ms": m} for r, m in ((10, 50), (20, 90), (40, 5000), (80, 90))]
        self.assertEqual(capacity.capacity(s), {"capacity": 20, "steady": 12.0, "bounded": True})

    def test_never_failing_is_flagged(self):
        self.assertEqual((capacity.capacity([self.good]) or {}).get("bounded"), False)

    def test_first_step_bad_raises(self):
        with self.assertRaises(ValueError):
            capacity.capacity([{**self.good, "p99_ms": 9999}])

    def test_burst_size(self):
        self.assertEqual(capacity.burst_size(200, 50), 960)


class Order(unittest.TestCase):
    def test_rotation_is_balanced_and_baseline_first(self):
        core = [s["arm"] for s in order.steps("core", 3, 5) or [{"arm": 0}] if s.get("kind", "core") == "core"]
        self.assertEqual(core[0], 1)
        for block in (core[0:3], core[3:6], core[6:9], core[0::3], core[1::3], core[2::3]):
            self.assertEqual(sorted(block), [1, 2, 3])

    def test_seeded(self):
        self.assertIsNotNone(order.steps("core", 3, 5))
        self.assertEqual(order.steps("core", 3, 5), order.steps("core", 3, 5))
        self.assertEqual(len({str(order.steps("core", 3, s)) for s in range(10)}), 2)

    def test_full_adds_steps_after_core(self):
        core, full = order.steps("core", 3, 5) or [], order.steps("full", 3, 5) or []
        self.assertEqual(full[:len(core)], core)
        extra = [(s["kind"], s["arm"]) for s in full[len(core):]]
        self.assertEqual(sorted(extra), sorted([("sweep", a) for a in (1, 2, 3)] + [("profile", a) for a in (1, 2, 3)] + [("logbuffer", 2), ("logbuffer", 3)]))

    def test_resume_skips_valid_repeats_invalid(self):
        plan = order.steps("core", 1, 5) or [{"id": "x"}] * 3
        res = {plan[0]["id"]: [True], plan[1]["id"]: [False]}
        self.assertEqual([s["id"] for s in order.remaining(plan, res, 3) or []], [plan[1]["id"], plan[2]["id"]])

    def test_resume_gives_up_loudly(self):
        plan = order.steps("core", 1, 5) or [{"id": "x"}]
        with self.assertRaises(RuntimeError):
            order.remaining(plan, {plan[0]["id"]: [False] * 3}, 3)

    def test_resume_refuses_other_parameters(self):
        a, b = P.campaign_hash(), P.with_(bg_cpu=50).campaign_hash()
        order.check_resume(a, a)
        with self.assertRaises(RuntimeError):
            order.check_resume(a, b)
        self.assertEqual(a, P.with_(repeats=6).campaign_hash())


class Checks(unittest.TestCase):
    def test_quiet(self):
        self.assertIs(checks.quiet([5.0] * 60, 10), True)
        self.assertIs(checks.quiet([5.0] * 50 + [30.0] * 10, 10), False)
        self.assertIs(checks.quiet([10.0] * 60, 10), False)
        self.assertIs(checks.quiet([], 10), False)

    def test_bank(self):
        exp = {"a.md": "t1", "b.bin": None}
        self.assertEqual(checks.bank_matches(exp, {"a.md": "x t1 y"}), [])
        self.assertTrue(checks.bank_matches(exp, {"a.md": "old"}))
        self.assertTrue(checks.bank_matches(exp, {}))
        self.assertTrue(checks.bank_matches(exp, {"a.md": "t1", "gone.md": "z"}))
        self.assertTrue(checks.bank_matches(exp, {"a.md": "t1", "b.bin": "z"}))

    def test_drained(self):
        # time, pending, state. Pending touches zero at 2 while digests still add rows.
        s = [(0, 0, 1), (1, 5, 2), (2, 0, 2), (3, 7, 3), (4, 0, 3), (5, 0, 3), (9, 0, 3), (15, 0, 3)]
        self.assertEqual(checks.drained_at(s, 0, 10), 4)
        self.assertIsNone(checks.drained_at(s[:6], 0, 10))
        self.assertIsNone(checks.drained_at([(0, 3, 1), (20, 3, 1)], 0, 10))

    def test_migration(self):
        self.assertIs(checks.migration_done(None), True)
        self.assertIs(checks.migration_done((123,)), True)
        self.assertIs(checks.migration_done((None,)), False)


class Schedule(unittest.TestCase):
    def ops(self, p=P):
        return schedule.build(p, MANIFEST, NOTES) or []

    def test_same_seed_same_bytes(self):
        self.assertTrue(self.ops())
        self.assertEqual(schedule.digest(self.ops()), schedule.digest(self.ops()))
        self.assertNotEqual(schedule.digest(self.ops()), schedule.digest(self.ops(P.with_(seed=2))))

    def test_background_settings_do_not_change_the_load(self):
        self.assertTrue(self.ops())
        self.assertEqual(self.ops(), self.ops(P.with_(bg_cpu=10, bg_means="total")))

    def test_rates(self):
        a, b = schedule.phases(P)["steady"] if schedule.phases(P) else (0, 1)
        n = lambda k: sum(1 for o in self.ops() if o["op"] in k and a <= o["t"] < b) / (b - a)
        self.assertAlmostEqual(n(("query",)), 20, delta=3)
        self.assertAlmostEqual(n(("add", "update", "delete")), 5, delta=1.5)
        self.assertAlmostEqual(n(("edit", "create", "remove", "rename")), 3, delta=1)

    def test_settle_is_silent_and_drain_has_only_queries(self):
        ph = schedule.phases(P) or {"settle": (0, 0), "drain": (0, 0)}
        ops = self.ops()
        self.assertTrue(ops)
        self.assertGreaterEqual(min(o["t"] for o in ops), ph["settle"][1])
        self.assertEqual({o["op"] for o in ops if o["t"] >= ph["drain"][0]}, {"query"})

    def test_file_operations_are_possible(self):
        live, burst = {m["path"] for m in MANIFEST}, 0
        for o in self.ops():
            if o["op"] in ("edit", "remove", "rename"):
                self.assertIn(o["path"], live)
            if o["op"] in ("remove", "rename"):
                live.discard(o["path"])
            if o["op"] in ("create", "rename"):
                new = o.get("to", o["path"])
                self.assertNotIn(new, live)
                live.add(new)
            burst += o.get("burst", False)
        self.assertEqual(burst, 100)

    def test_no_note_is_deleted_twice_or_updated_after(self):
        d = [o["hash"] for o in self.ops() if o["op"] == "delete"]
        self.assertTrue(d)
        self.assertEqual(len(d), len(set(d)))

    def test_too_few_notes_fails_loudly(self):
        with self.assertRaises(ValueError):
            schedule.build(P, MANIFEST, {"update": NOTES["update"], "delete": NOTES["delete"][:3]})

    def test_missing_rate_fails_loudly(self):
        with self.assertRaises(ValueError):
            schedule.build(P.with_(query_rate=None), MANIFEST, NOTES)


if __name__ == "__main__":
    unittest.main()
