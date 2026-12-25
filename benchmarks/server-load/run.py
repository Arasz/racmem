"""One run of one arm: preflight, phases, postflight. Always leaves result.json, valid or not."""
import collections
import json
import math
import os
import re
import shutil
import signal
import subprocess
import sys
import time

import arms
import bank
import burn
import checks
import gate
import golden
import metrics
import sampler
import schedule
import serverlog
from arms import HarnessError, need
from stats import percentile

SERVER_METRICS = ("job.", "drain.", "write.", "scheduler.", "metrics.", "logs.", "search.total", "query", "mcp.dispatch")


def busy_before(p, require_quiet=False, patience=0):
    """Mean machine load before the run. A busy machine is recorded, and stops the run only with require_quiet."""
    end = time.time() + patience
    while True:
        s = [sampler.busy(1) for _ in range(p.quiet_seconds if require_quiet else min(10, p.quiet_seconds))]
        mean = sum(s) / len(s)
        if not require_quiet or checks.quiet(s, p.quiet_percent, min(10, len(s))):
            return mean
        need(time.time() < end, f"the machine is not quiet: mean {mean:.1f}% busy, limit {p.quiet_percent}% in every 10 s window")


def power():
    batt = subprocess.run(["pmset", "-g", "batt"], capture_output=True, text=True).stdout
    therm = subprocess.run(["pmset", "-g", "therm"], capture_output=True, text=True).stdout
    need("AC Power" in batt, "not on mains power")
    limit = re.search(r"CPU_Speed_Limit\s*=\s*(\d+)", therm)
    need(not limit or limit[1] == "100", f"thermal limit is active: {therm}")


def child(name, *args, cwd):
    with open(cwd / f"{name}.err", "w") as err:
        return subprocess.Popen([sys.executable, str(arms.HERE / name), *map(str, args)], cwd=cwd, stdin=subprocess.DEVNULL, stderr=err)


def profile_commands(pid, folder, ph):
    """(start time, command). Only for runs of kind 'profile', which never count for latency."""
    out = [(ph["warmup"][0], ["dotnet-counters", "collect", "-p", str(pid), "--format", "csv", "-o", str(folder / "counters.csv"),
                              "--counters", "System.Runtime,AiRaccoon.MemoryTools,AiRaccoon.Background"])]
    for name, at in (("steady", ph["steady"][0]), ("vacuum", ph["event"][0]), ("burst", ph["burst"][0])):
        out.append((at, ["dotnet-trace", "collect", "-p", str(pid), "--duration", "00:00:01:00", "--profile", "dotnet-common,dotnet-sampled-thread-time",
                         "-o", str(folder / f"{name}.nettrace")]))
        out.append((at + 20, ["sample", str(pid), "10", "-file", str(folder / f"{name}.sample.txt")]))
    return sorted(out, key=lambda x: x[0])


def execute(p, arm, kind, folder, duty, run_id, require_quiet=False, patience=0, calibrate_to=None):
    """p carries the frozen rates. calibrate_to: find the duty under this load instead of using `duty`."""
    folder.mkdir(parents=True)
    res = {"id": run_id, "arm": arm, "kind": kind, "valid": False, "problems": [], "hard_failures": [], "metrics": {}, "server_metrics": {}, "params": p.dict(), "duty": duty}
    problem = res["problems"].append
    procs, timed, profilers, s, rx, burner, db = [], [], [], None, None, None, None
    try:
        # Preflight.
        arms.check_install(arm)
        gate.require(arm, p)
        power()
        g, h, root = golden.load(p, arm), golden.home(p), folder / "root"
        live = h / "corpus"
        need(shutil.disk_usage(folder).free > 5e9 + 3e6 * g["bank_mb"], "not enough free disk space")
        res["busy_before"] = busy_before(p, require_quiet, patience)
        manifest, notes = (json.loads((h / f"{n}.json").read_text()) for n in ("manifest", "notes"))
        golden.clone(h / "corpus.orig", live)
        golden.clone(h / f"a{arm}", root)
        ops, rel = schedule.build(p, manifest, notes), schedule.phases(p)
        (folder / "ops.jsonl").write_text("".join(json.dumps(o) + "\n" for o in ops))
        res["schedule_hash"] = schedule.digest(ops)
        due = metrics.vacuum_due(rel["event"][0] + p.vacuum_after, rel["burst"][0], p.vacuum_every) if p.event else []
        now = int(time.time())
        first_due = due[0] if due else 86400        # without an event window: not in this run
        bank.edit(root, [("UPDATE maintenance_jobs SET last_run_at=?", (now,)),
                         ("UPDATE maintenance_jobs SET last_run_at=? WHERE name='vacuum'", (now - 86400 + first_due,)),
                         bank.setting("maintenance.checkpoint-interval-minutes.global", p.interval_min), bank.setting("extract.interval-minutes.global", p.interval_min),
                         *([bank.setting("logs.buffer-capacity.global", p.log_buffer)] if p.log_buffer else [])])
        rx = arms.Receiver(folder)
        s = arms.Server(arm, root, folder, rx.port)
        start, ph = s.started, {k: (s.started + a, s.started + b) for k, (a, b) in rel.items()}
        res["identity"], res["start"], res["vacuum_due"] = s.assert_identity(), start, [now + x - start for x in due]
        timed += [(start + x, "vacuum") for x in due[1:]]
        if kind == "profile":
            timed += profile_commands(s.p.pid, folder, ph)
        timed.sort(key=lambda x: x[0])

        def until(t):
            while time.time() < t:
                need(s.p.poll() is None, f"server crashed with {s.p.returncode}")
                while timed and time.time() >= timed[0][0]:
                    what = timed.pop(0)[1]
                    if what == "vacuum":
                        bank.vacuum_now(root)
                    else:
                        with open(folder / "profile.log", "a") as log:
                            profilers.append(subprocess.Popen(what, cwd=folder, stdin=subprocess.DEVNULL, stdout=log, stderr=log))
                time.sleep(min(.25, max(0, t - time.time())))

        sam = child("sampler.py", s.p.pid, root, folder / "samples.jsonl", os.getpid(), cwd=folder)
        job = {"port": s.port, "token": s.token, "ops": str(folder / "ops.jsonl"), "start": start, "ids": golden.ids(p), "corpus": str(live),
               "probe_from": ph["warmup"][0] + 1, "probe_to": ph["burst"][0], "probe_every": p.probe_every}
        arms.write_json(folder / "files.job.json", {**job, "out": str(folder / "files.json")})
        arms.write_json(folder / "load.job.json", {**job, "out": str(folder / "client.jsonl")})
        gen, edi = child("load.py", folder / "load.job.json", cwd=folder), child("files.py", folder / "files.job.json", cwd=folder)
        procs += [sam, gen, edi]

        # Settle: nothing may be pending, migrating or digested again.
        db = bank.live(root)
        before = bank.state(db)
        until(ph["settle"][1] - 1)
        after = bank.state(db)
        if after[0] or not bank.migrated(db) or before[2] != after[2]:
            problem(f"not settled: {before} then {after}")
        until(ph["warmup"][0])
        if calibrate_to is not None:
            res["calibration"] = burn.calibrate(calibrate_to)
            res["duty"] = duty = res["calibration"]["duty"]
        burner = burn.Burner(duty)
        until(ph["burst"][0])

        # Burst and drain: watch the file rows.
        seen, drained, last_edit = [], None, ph["burst"][0] + (p.burst_seconds if p.burst_files else 0)
        while time.time() < ph["drain"][1]:
            until(min(time.time() + 2, ph["drain"][1]))
            pending, file_rows, newest = bank.state(db)
            seen.append((time.time(), file_rows, newest))
            drained = drained or checks.drained_at(seen, last_edit, p.stable)
            if drained and pending == 0 and time.time() >= ph["burst"][1]:
                break
        if gen.poll() is None:
            gen.send_signal(signal.SIGTERM)
        need(gen.wait(120) == 0, "load generator failed, see load.py.err")
        need(edi.wait(60) == 0, "file editor failed, see files.py.err")
        if drained:     # late note writes may still be embedding
            end = time.time() + 30
            while bank.state(db)[0] and time.time() < end:
                time.sleep(1)
        res["pending_final"] = bank.state(db)[0]
        db.close()
        background, burner = burner.stop(), None
        c = arms.Client(s)
        res["skipped_reported"] = sum(w["skippedCount"] for x in golden.ids(p) for w in c.must("get_watch_status", projectId=x)["watches"])
        for q in profilers:
            if q.poll() is None and q.args[0] == "dotnet-counters":
                q.send_signal(signal.SIGINT)
            need(q.wait(180) == 0, f"{q.args[0]} exit code {q.returncode}, see profile.log")
        res["identity_end"] = s.assert_identity()
        arms.stop_process(sam, 10)
        s.stop()
        rx.stop()
        evaluate(res, p, folder, root, live, manifest, ops, ph, drained, background, c.calls)
        res["valid"] = not res["problems"]
    except (HarnessError, OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as e:
        problem(f"{type(e).__name__}: {e}")
        if "crashed" in str(e):
            res["hard_failures"].append(str(e))
    finally:
        if burner:
            burner.stop()
        for q in (*procs, *profilers):
            if q.poll() is None:
                q.kill()
                q.wait()
        if s:
            s.kill()
        if rx:
            rx.stop()
    arms.write_json(folder / "result.json", res)
    return res


def evaluate(res, p, folder, root, live, manifest, ops, ph, drained, background, extra_calls):
    problem, hard = res["problems"].append, res["hard_failures"].append
    with open(folder / "client.jsonl") as a, open(folder / "samples.jsonl") as b, open(folder / "server.log") as c:
        rows, samples, evs = [json.loads(x) for x in a], [json.loads(x) for x in b], serverlog.events(c)
    files, jobs, start = json.loads((folder / "files.json").read_text()), serverlog.jobs(evs), res["start"]

    # Telemetry must reconcile in every run, at the full rate.
    calls = collections.Counter(extra_calls)
    calls.update((r["tool"], r["result"]) for r in rows)
    calls.update({("query", k): v for k, v in files["calls"].items() if v})
    summary, wrong = gate.telemetry(folder / "otlp.bin", dict(calls), set(arms.ledger()["instances"]))
    arms.remember("instances", summary["instances"])
    for w in wrong:
        problem(f"telemetry: {w}")
    res["telemetry"] = {"client": sum(calls.values()), "spans": sum(summary["spans"].values()), "counter": sum(summary["counters"].values())}
    res["runtime"], res["background"] = summary["runtime"], summary["background"]

    for e in files["errors"]:
        problem(f"file editor: {e}")
    if files["done"] != files["planned"] or files["late_max"] > 1:
        problem(f"file edits {files['done']}/{files['planned']}, latest {files['late_max']:.2f} s late")
    provider = serverlog.providers(evs)
    if provider != {p.expected_provider or arms.PROVIDERS.get(p.device)}:
        problem(f"embedding provider {sorted(provider)}")
    res["events"] = {n: [round(b - start, 1) for k, _, b in jobs if k == n and ph["warmup"][0] <= b < ph["drain"][0]] for n in (*metrics.EVENTS, "sweep")}
    late = None
    if p.event:
        for n in metrics.EVENTS:
            if not res["events"][n]:
                problem(f"{n} did not run inside the load window")
        ran = sorted(a - start for n, a, _ in jobs if n == "vacuum" and a >= ph["warmup"][0])
        # The product may run it twice for one due time (two passes at once), so only a missing run is a fault.
        waits = [min((a - d for a in ran if a >= d - 1), default=math.inf) for d in res["vacuum_due"]]
        late = max(waits, default=None)
        if late is None or late > p.interval_min * 60 + 60:
            problem(f"VACUUM due at {res['vacuum_due']} s, ran at {ran} s")
    if res["kind"] == "sweep":
        res["sweeps"] = [e["text"].strip() for e in evs if e["id"] == 534]
        if not res["events"]["sweep"]:
            problem("no scheduled sweep inside the load window")
    for e in evs:
        if e["id"] in (542, 546):
            hard(f"event {e['id']}: {e['text'].strip()[:200]}")

    db = bank.final(root)
    mismatch = checks.bank_matches(golden.expected(manifest, p.projects, ops, files["last"]), bank.stored_files(db, str(live)))
    res["mismatch"] = {"count": len(mismatch), "first": mismatch[:10]}
    if drained and mismatch:
        hard(f"bank does not match the corpus: {len(mismatch)} files, {mismatch[:3]}")
    if drained and res["pending_final"]:
        hard(f"{res['pending_final']} rows still pending")
    try:
        res["integrity"] = db.execute("PRAGMA integrity_check").fetchone()[0]
        if res["integrity"] != "ok":
            hard(f"integrity_check: {res['integrity']}")
    except Exception as e:
        problem(f"integrity_check did not run: {e}")
    by = collections.defaultdict(list)
    for name, value in db.execute("SELECT name, value FROM metrics WHERE recorded_at >= ?", (int(ph["warmup"][0]),)):
        by[name].append(value)
    db.close()
    if not by:
        problem("the bank holds no metrics rows of this run")
    res["server_metrics"] = {n: {"count": len(v), "sum": sum(v), "p50": percentile(v, 50), "p95": percentile(v, 95), "max": max(v)}
                             for n, v in sorted(by.items()) if n.startswith(SERVER_METRICS)}
    m = metrics.compute([r for r in rows if r["first"]], files["probes"], samples, jobs, ph, drained, drained is None or not mismatch)
    m.update(background_cpu_s=background[0], background_pct=background[1], vacuum_late_s=late, pending_final=res["pending_final"],
             **{n.replace(".", "_"): sum(by.get(n, [])) for n in ("logs.dropped", "metrics.dropped", "metrics.abandoned")})
    res["metrics"] = m
    res["steady_pending"] = [x["pending"] for x in samples if "pending" in x and ph["steady"][0] <= x["t"] < ph["steady"][1]]
    if "outside_cpu_mean" not in m:
        problem("no outside-load samples")
    if (math.inf if m["slip_p99_ms"] is None else m["slip_p99_ms"]) > p.slip_ms:
        problem(f"generator slip p99 {m['slip_p99_ms']} ms, limit {p.slip_ms} ms")
