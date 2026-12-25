"""Campaign: gate, golden bank, ramp, rotated runs. State is on disk, so a stopped campaign resumes."""
import json
import math
import time

import arms
import burn
import capacity
import gate
import golden
import order
import report
import run
import schedule

MAX_TRIES = 3
RAMP_QUERY, RAMP_EDIT = (5, 10, 20, 40, 80, 160), (.5, 1, 2, 4, 8, 16)
SWEEP_SECONDS = 80 * 60


def results(folder):
    """step id -> valid flags. A run without result.json was interrupted and does not count."""
    out = {}
    for f in sorted(folder.glob("runs/*/result.json")):
        r = json.loads(f.read_text())
        out.setdefault(r["id"], []).append(r["valid"])
    return out


def params_for(p, kind):
    if kind == "sweep":
        rest = sum(b - a for n, (a, b) in schedule.phases(p).items() if n != "steady")
        return p.with_(steady=max(p.steady, SWEEP_SECONDS - rest))
    return p.with_(log_buffer=16384) if kind == "logbuffer" else p


def estimate(p, steps):
    """Seconds with every drain at its limit, plus cooldown and 2 min per run for preparation and evaluation."""
    return sum(sum(b - a for a, b in schedule.phases(params_for(p, s["kind"])).values()) + p.cooldown + 120 for s in steps)


def log(text):
    print(time.strftime("%H:%M:%S"), text, flush=True)


def fresh(folder, tag):
    n = 1
    while (folder / f"ramp/{tag}-{n}").exists():
        n += 1
    return folder / f"ramp/{tag}-{n}"


def ramp(p, duty, folder, options):
    """Capacity on the first arm: query rate, then edit rate, then burst size. Rates given by the user are kept."""
    short = p.with_(settle=20, warmup=30, steady=150, event=0, burst=0, drain=0, burst_files=0, burst_seconds=0)
    done, first = {}, p.arm_list()[0]

    def step(q, tag):
        r = run.execute(q, first, "ramp", fresh(folder, tag), duty, tag, **options)
        bad = [x for x in r["problems"] if "slip" not in x]
        arms.need(not bad and not r["hard_failures"], f"ramp step {tag} is invalid: {bad or r['hard_failures']}")
        return r

    def climb(rates, make, name):
        steps, q = [], done.get("percentile")
        for rate in rates:
            r = step(make(rate), f"{name}{rate}")
            m = r["metrics"]
            log(f"ramp {name} {rate}/s: p99 {m['query_p99_steady_ms']:.0f} ms, errors {m['error_rate']:.2%}, slip {m['slip_p99_ms']:.1f} ms, pending max {m.get('pending_max')}")
            # A generator that slips cannot prove the rate, so the step counts as failed.
            slow = m["slip_p99_ms"] > p.slip_ms
            steps.append({"rate": rate, **{f"p{x}_ms": math.inf if slow else m[f"query_p{x}_steady_ms"] for x in (50, 95, 99)}, "error_rate": m["error_rate"], "pending": r["steady_pending"], "slip_ms": m["slip_p99_ms"]})
            if q is None:
                q = done["percentile"] = capacity.percentile_for(steps[0])
                if q != 99:
                    log(f"p99 is over 1 s at the lowest rate already; the ramp uses p{q} instead")
            if not capacity.step_ok(steps[-1], q):
                break
        return steps, capacity.capacity(steps, q)
    if p.query_rate is None:
        done["query_steps"], done["query"] = climb(RAMP_QUERY, lambda x: short.with_(query_rate=x, edit_rate=RAMP_EDIT[0]), "query")
        p = p.with_(query_rate=done["query"]["steady"])
    if p.edit_rate is None:
        done["edit_steps"], done["edit"] = climb(RAMP_EDIT, lambda x: short.with_(query_rate=p.query_rate, edit_rate=x), "edit")
        p = p.with_(edit_rate=done["edit"]["steady"])
    if p.burst_files is None:
        r = step(short.with_(query_rate=p.query_rate, edit_rate=p.edit_rate, steady=60, burst=60, drain=900, burst_files=300, burst_seconds=p.burst_seconds), "burst300")
        took = r["metrics"]["burst_drain_s"]
        arms.need(took not in (None, math.inf), "the 300-file burst did not drain")
        files = json.loads((golden.home(p) / "golden.json").read_text())["files"]
        p = p.with_(burst_files=min(capacity.burst_size(300, took), files // 2))
        done["burst"] = {"files": 300, "seconds": took}
    return p, done


def under_load(p, folder, options):
    """Mode 'total': the duty that gives bg_cpu percent in total with the first arm under load. Frozen afterwards."""
    q = p.with_(settle=20, warmup=200, steady=30, event=0, burst=0, drain=0, burst_files=0, burst_seconds=0)
    r = run.execute(q, p.arm_list()[0], "calibrate", fresh(folder, "total"), 0.0, "total", calibrate_to=p.bg_cpu, **options)
    arms.need("calibration" in r, f"calibration under load failed: {r['problems']}")
    return r["calibration"]["duty"]


def freeze(p, state, folder, options):
    """Rates and duty, measured once, then the same for all arms."""
    if "rates" not in state:
        others = p.bg_means == "others"
        guess = p.with_(query_rate=p.query_rate or RAMP_QUERY[1], edit_rate=p.edit_rate or RAMP_EDIT[0])
        duty = burn.fixed_duty(p.bg_cpu) if others else under_load(guess, folder, options)
        q, state["ramp"] = ramp(p, duty, folder, options)
        state["duty"] = duty if others else under_load(q, folder, options)
        state["rates"] = [q.query_rate, q.edit_rate, q.burst_files]
        arms.write_json(folder / "state.json", state)
    q, e, b = state["rates"]
    log(f"frozen: {q} queries/s, {e} edits/s, burst {b} files, duty {state['duty']:.3f}")
    return p.with_(query_rate=q, edit_rate=e, burst_files=b), state["duty"]


def execute(p, name, require_quiet=False, patience=1800, dry_run=False):
    folder, chosen = arms.WORK / "campaigns" / name, p.arm_list()
    plan = order.steps(p.profile, p.repeats, p.seed, chosen)
    if dry_run:
        left = order.remaining(plan, results(folder), MAX_TRIES, strict=False)
        for s in plan:
            print(("todo " if s in left else "done ") + s["id"])
        print(f"at most {estimate(p, left) / 3600:.1f} h for {len(left)} runs, plus gate, golden bank and ramp once")
        return None
    folder.mkdir(parents=True, exist_ok=True)
    f = folder / "state.json"
    identity = f"{p.campaign_hash()}:" + ",".join(arms.config(a)["hash"][:12] for a in chosen)
    state = json.loads(f.read_text()) if f.exists() else {"hash": identity, "params": p.dict()}
    order.check_resume(state["hash"], identity)
    arms.write_json(f, state)
    options = {"require_quiet": require_quiet, "patience": patience}
    for arm in chosen:
        arms.check_install(arm)
        if not gate.passed(arm, p):
            log(f"telemetry gate, arm {arm}")
            gate.run_gate(arm, p)
    log("golden bank")
    golden.ensure(p, chosen)
    p, duty = freeze(p, state, folder, options)
    while left := order.remaining(plan, results(folder), MAX_TRIES, strict=False):
        done = results(folder)
        arms.need(any(any(v) for v in done.values()) or all(len(v) < MAX_TRIES for v in done.values()),
                  f"the first step failed {MAX_TRIES} times, so the setup is wrong or the load is too high for this machine")
        s = left[0]
        n = len(list(folder.glob(f"runs/{s['id']}-t*"))) + 1
        log(f"{s['id']} (arm {s['arm']}), try {n}, {len(left)} runs left")
        r = run.execute(params_for(p, s["kind"]), s["arm"], s["kind"], folder / f"runs/{s['id']}-t{n}", duty, s["id"], **options)
        log(f"{s['id']}: {'valid' if r['valid'] else 'INVALID'} {r['problems']} {r['hard_failures']}")
        report.build(folder)
        if len(left) > 1:
            time.sleep(p.cooldown)
    return report.build(folder)
