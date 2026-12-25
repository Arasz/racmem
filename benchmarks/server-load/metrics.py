"""Per-run figures from the raw logs. Times are epoch seconds; errors have infinite latency."""
import math

import serverlog
from stats import percentile

EVENTS = ("vacuum", "wal-checkpoint", "extraction")     # the jobs every arm logs
WRITES = ("add", "update", "delete")


def vacuum_due(first, end, every):
    """Offsets at which VACUUM must be due."""
    return list(range(int(first), int(end), int(every)))


def compute(rows, probes, samples, jobs, ph, drained, complete, pad=5):
    def ms(r):
        return (r["end"] - r["sched"]) * 1000 if r["result"] == "success" else math.inf

    def lat(ops, *names):
        spans = [ph[n] for n in names]
        return [(r["sched"], ms(r)) for r in rows if r["op"] in ops and any(a <= r["sched"] < b for a, b in spans)]

    def pct(x, q):
        return percentile([v for _, v in x], q)
    query, write = lat(("query",), "steady"), lat(WRITES, "steady")
    main = [j for j in jobs if j[0] in EVENTS]
    inside, _ = serverlog.split(lat(("query",), "steady", "event"), main, pad)
    _, calm = serverlog.split(query, main, pad)
    found = [v * 1000 for t, v in probes if ph["steady"][0] <= t < ph["event"][1]]
    vacuums = [(a, b) for n, a, b in jobs if n == "vacuum" and a >= ph["warmup"][0]]

    def during(ops):    # requests open at any moment of a vacuum
        return [ms(r) for r in rows if r["op"] in ops and any(r["sched"] <= b and r["end"] >= a for a, b in vacuums)]
    vq, vw, calm95 = during(("query",)), during(WRITES), pct(calm, 95)
    out = {
        **{f"query_p{q}_steady_ms": pct(query, q) for q in (50, 95, 99)},
        "query_p99_steady_without_jobs_ms": pct(calm, 99),
        "query_p95_event_ms": pct(inside, 95), "query_event_count": len(inside),
        "query_p99_burst_ms": pct(lat(("query",), "burst"), 99),
        **{f"write_p{q}_steady_ms": pct(write, q) for q in (50, 95, 99)},
        "write_max_ms": max((v for _, v in write), default=None),
        "vacuum_count": len(vacuums), "vacuum_ms": max(((b - a) * 1000 for a, b in vacuums), default=None),
        "query_max_vacuum_ms": max(vq, default=None), "write_max_vacuum_ms": max(vw, default=None), "requests_during_vacuum": len(vq) + len(vw),
        "vacuum_query_effect_ms": percentile(vq, 95) - calm95 if vq and calm95 not in (None, math.inf) else None,
        "searchable_p95_ms": percentile(found, 95), "searchable_max_ms": max(found, default=None),
        "searchable_over_10s": sum(v > 10_000 for v in found), "searchable_count": len(found),
        "burst_drain_s": None if not complete else math.inf if drained is None else drained - ph["burst"][0],
        "error_rate": sum(r["result"] != "success" for r in rows) / max(1, len(rows)),
        "bank_busy": sum(r["code"] == "bank-busy" for r in rows),
        "slip_p99_ms": percentile([(r["sent"] - r["sched"]) * 1000 for r in rows], 99), "requests": len(rows),
    }
    end = drained or ph["drain"][1]
    s = [x for x in samples if ph["warmup"][0] <= x["t"] <= end and "cpu" in x]
    if s:
        out.update(cpu_s=s[-1]["cpu"] - s[0]["cpu"], bytes_written=s[-1]["written"] - s[0]["written"], rss_max=max(x["rss"] for x in s),
                   footprint_max=max((x.get("footprint", 0) for x in s)), wal_max=max(x["db-wal"] for x in s), pending_max=max((x.get("pending", 0) for x in s)))
        load = [x for x in s if x["t"] < ph["burst"][1]]
        for name, key in (("machine_busy", "busy"), ("outside_cpu", "outside_pct"), ("foreign_racmem_cpu", "foreign_racmem_pct")):
            v = [x[key] for x in load if key in x]
            if v:
                out[f"{name}_mean"], out[f"{name}_max"] = sum(v) / len(v), max(v)
    return out
