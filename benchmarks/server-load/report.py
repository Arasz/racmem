"""Campaign report: each candidate arm against the base arm; the twin arm against base is the A/A noise floor."""
import json
import math
import pathlib
import statistics

import arms
from stats import noise_floor, verdict

RULES = [   # metric, relative threshold, absolute threshold, note (plan section 12)
    ("query_p99_steady_ms", .15, 10, "Errors count as infinite latency."),
    ("query_p95_event_ms", .20, 0, "Few samples per event."),
    ("write_p99_steady_ms", .15, 10, "A 5 s busy timeout can hide above p99: see write_max_ms."),
    ("searchable_p95_ms", .20, 250, "Polling rounds up by 0.1 s. See maximum and count over 10 s."),
    ("burst_drain_s", .20, 0, "Only runs whose bank matches the corpus. inf = over the limit."),
    ("cpu_s", .15, 0, "Less CPU can mean deferred work."),
    ("bytes_written", .15, 0, "Less writing can mean deferred work."),
    ("bank_busy", 0, 0, "Full separation only."),
    ("logs_dropped", 0, 0, "Full separation only. The default log buffer is larger in the PR."),
]
VACUUM = ["vacuum_count", "vacuum_ms", "vacuum_late_s", "requests_during_vacuum", "query_max_vacuum_ms", "write_max_vacuum_ms", "vacuum_query_effect_ms"]
CONTEXT = ["query_p50_steady_ms", "query_p95_steady_ms", "query_p99_steady_without_jobs_ms", "query_p99_burst_ms", "query_event_count",
           "write_p50_steady_ms", "write_p95_steady_ms", "write_max_ms", "searchable_max_ms", "searchable_over_10s", "error_rate", "requests",
           "rss_max", "footprint_max", "wal_max", "pending_max", "pending_final", "background_cpu_s", "metrics_dropped", "metrics_abandoned"]


def usable(r):
    return r["kind"] == "core" and r["valid"]


def values(runs, arm, name, without=()):
    return [r["metrics"].get(name) for r in runs if r["arm"] == arm and usable(r) and r["id"] not in without]


def outside_flags(runs, tolerance):
    """Ids of usable runs whose outside CPU is far from the median of all of them, or unknown."""
    v = {r["id"]: r["metrics"].get("outside_cpu_mean") for r in runs if usable(r)}
    known = [x for x in v.values() if x is not None]
    mid = statistics.median(known) if known else 0
    return {k for k, x in v.items() if x is None or abs(x - mid) > tolerance}


def show(v):
    if v is None:
        return "-"
    return f"{v:,.0f}" if isinstance(v, int) or (math.isfinite(v) and abs(v) >= 1000) else f"{v:.3g}"


def table(head, rows):
    return ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)] + ["| " + " | ".join(map(str, r)) + " |" for r in rows] + [""]


def build(folder):
    folder = pathlib.Path(folder)
    runs = sorted((json.loads(f.read_text()) for f in folder.glob("runs/*/result.json")), key=lambda r: r.get("start") or 0)
    arms.need(runs, f"no finished run in {folder}")
    used = sorted({r["arm"] for r in runs})
    role = {a: arms.config(a)["role"] for a in used}
    base, twin = (next((a for a in used if role[a] == x), None) for x in ("base", "twin"))
    tolerance = runs[0]["params"]["outside_tolerance"]
    flags, heads = outside_flags(runs, tolerance), [f"Arm {a}" for a in used]

    def across(name):
        return [" / ".join(map(show, values(runs, a, name))) or "-" for a in used]
    out = [f"# Load benchmark: {folder.name}", ""] + table(["Arm", "Name", "Role", "Version"], [[a, arms.config(a)["name"], role[a], arms.config(a)["version"]] for a in used])
    out += ["The verdict is candidate against base. The twin is functionally equal to base, so their difference is the noise floor: "
            "a candidate's difference counts only above it. One value per run, in time order.", ""]
    for cand in [a for a in used if role[a] == "candidate"]:
        rows = []
        for name, rel, abs_, note in RULES:
            def judge(without=()):
                b, c, t = (values(runs, a, name, without) for a in (base, cand, twin))
                return verdict(b, c, rel, abs_, floor=t)["outcome"]
            b, t = values(runs, base, name), values(runs, twin, name)
            noise = show(noise_floor(b, t)) if b and t and None not in b + t else "-"
            limit = "separation" if not rel else f"{rel:.0%}" + (f" and {abs_}" if abs_ else "")
            rows.append([name, *across(name), noise, limit, f"**{judge()}**", judge(flags), note])
        out += [f"## Verdict: arm {cand} against arm {base}", ""] + table(["Metric", *heads, "A/A noise", "Threshold", f"Arm {cand} is", "Without flagged runs", "Note"], rows)
    out += ["With 3 against 3 runs, full separation happens by chance in 1 of 10 cases per metric. Confirm any hit with 3 more runs of base and candidate. "
            "\"No difference found\" and \"within noise\" are not \"no difference\". PR #1046 does not change file watching itself.", ""]
    out += ["## VACUUM", "", "Made due through the job ledger at the same offset in every run, then hourly.", ""] + table(["Metric", *heads], [[n, *across(n)] for n in VACUUM])
    out += ["## Outside load per run", "", "Percent of the whole machine during load. Outside = busy CPU that the harness did not start. "
            f"Flagged = more than {tolerance} points from the median.", ""]
    keys = ("outside_cpu_mean", "outside_cpu_max", "foreign_racmem_cpu_mean", "foreign_racmem_cpu_max", "machine_busy_mean", "background_pct", "slip_p99_ms")
    out += table(["Run", "Arm", "Valid", "Outside mean", "Outside max", "Foreign racmem mean", "Foreign racmem max", "Machine busy", "Background received", "Slip p99 ms", "Flag"],
                 [[r["id"], r["arm"], r["valid"], *(show(r["metrics"].get(k)) for k in keys), "**outside load differs**" if r["id"] in flags else ""] for r in runs])
    out += ["## Context figures", ""] + table(["Metric", *heads], [[n, *across(n)] for n in CONTEXT])
    hard = [[r["id"], r["arm"], h] for r in runs for h in r["hard_failures"]]
    out += ["## Hard failures", ""] + (table(["Run", "Arm", "Failure"], hard) if hard else ["None.", ""])
    bad = [[r["id"], r["arm"], "; ".join(r["problems"])[:300]] for r in runs if not r["valid"]]
    out += ["## Invalid runs", ""] + (table(["Run", "Arm", "Problems"], bad) if bad else ["None.", ""])
    names = sorted({n for r in runs for n in r["server_metrics"]})

    def cell(a, n):
        m = [r["server_metrics"][n] for r in runs if r["arm"] == a and usable(r) and n in r["server_metrics"]]
        return " / ".join(f"{x['count']}x p95 {show(x['p95'])}" for x in m) or "-"
    out += ["## Server metrics (explanation, not verdict)", ""] + table(["Name", *heads], [[n, *(cell(a, n) for a in used)] for n in names])
    extra = [[r["id"], r["arm"], r["valid"], *(show(r["metrics"].get(k)) for k in ("query_p99_steady_ms", "burst_drain_s", "logs_dropped", "rss_max")), r.get("sweeps")]
             for r in runs if r["kind"] != "core"]
    if extra:
        out += ["## Other runs (descriptive only)", ""] + table(["Run", "Arm", "Valid", "Query p99", "Burst drain s", "Logs dropped", "RSS max", "Sweeps"], extra)
    (folder / "report.md").write_text("\n".join(out))
    return folder / "report.md"
