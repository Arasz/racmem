#!/usr/bin/env python3
"""Load benchmark for installed racmem builds ("arms"). See README.md."""
import argparse
import dataclasses
import fcntl
import json
import os
import subprocess
import sys
import time

import arms
import burn
import campaign
import gate
import golden
import pack
import report
import run
from params import Params

SMOKE = dict(settle=20, warmup=15, steady=60, event=60, burst=30, drain=120, interval_min=1, vacuum_after=20, cooldown=0, bank_mb=10, notes=400, sweep_notes=16,
             query_rate=10.0, edit_rate=1.0, burst_files=30, folders=2, admin_per_min=4.0)


def arguments():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("command", choices=["pack", "gate", "golden", "run", "campaign", "report"])
    ap.add_argument("commit", nargs="?", help="pack: commit, branch or tag")
    ap.add_argument("--repo", default="/Users/arasz/RiderProjects/ai-raccoon", help="pack: git repository, only read")
    ap.add_argument("--role", default="candidate", choices=["candidate", "base", "twin"], help="pack: role in the report")
    ap.add_argument("--arm", type=int, help="pack, gate, run: arm number")
    ap.add_argument("--name", default="main", help="campaign name, or 'single' to report on single runs")
    ap.add_argument("--smoke", action="store_true", help="small bank and short phases")
    ap.add_argument("--kind", default="core", choices=["core", "sweep", "profile", "logbuffer"], help="run: which kind")
    ap.add_argument("--require-quiet", action="store_true", help="refuse a run on a busy machine; default: record the outside load")
    ap.add_argument("--quiet-wait", type=int, default=1800, help="with --require-quiet: seconds to wait")
    ap.add_argument("--dry-run", action="store_true", help="campaign: print order and time only")
    group = ap.add_argument_group("parameters (defaults in params.py)")
    for f in dataclasses.fields(Params):
        kind = next(k for n, k in (("str", str), ("float", float), ("int", int)) if n in str(f.type))
        group.add_argument("--" + f.name.replace("_", "-"), type=kind, dest="p_" + f.name)
    return ap.parse_args()


def single(p, a):
    arms.need(a.arm, "run needs --arm")
    arms.need(None not in (p.query_rate, p.edit_rate, p.burst_files), "run needs --query-rate, --edit-rate and --burst-files (or --smoke)")
    if not gate.passed(a.arm, p):
        gate.run_gate(a.arm, p)
    golden.ensure(p, [a.arm])
    total = p.bg_means == "total"
    name = f"{a.kind}-a{a.arm}-{time.strftime('%m%d-%H%M%S')}"
    r = run.execute(campaign.params_for(p, a.kind), a.arm, a.kind, arms.WORK / "campaigns/single/runs" / name, 0.0 if total else burn.fixed_duty(p.bg_cpu), name,
                    calibrate_to=p.bg_cpu if total else None, require_quiet=a.require_quiet, patience=a.quiet_wait)
    print(json.dumps({k: v for k, v in r.items() if k not in ("server_metrics", "steady_pending", "params", "runtime")}, indent=1))
    return 0 if r["valid"] and not r["hard_failures"] else 1


def main():
    a = arguments()
    given = {k[2:]: v for k, v in vars(a).items() if k.startswith("p_") and v is not None}
    p = Params(**{**(SMOKE if a.smoke else {}), **given})
    arms.WORK.mkdir(exist_ok=True)
    if a.command == "report":
        print(report.build(arms.WORK / "campaigns" / a.name))
        return 0
    if a.command == "campaign" and a.dry_run:
        campaign.execute(p, a.name, dry_run=True)
        return 0
    lock = open(arms.WORK / "lock", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise arms.HarnessError("another harness process is running") from None
    awake = subprocess.Popen(["caffeinate", "-dims", "-w", str(os.getpid())])
    try:
        if a.command == "pack":
            arms.need(a.commit and a.arm, "pack needs a commit and --arm N")
            print(json.dumps(pack.pack(a.repo, a.commit, a.arm, a.role), indent=1))
        elif a.command == "gate":
            for arm in [a.arm] if a.arm else p.arm_list():
                print(json.dumps(gate.run_gate(arm, p)), flush=True)
        elif a.command == "golden":
            golden.ensure(p, p.arm_list())
            print((golden.home(p) / "golden.json").read_text())
        elif a.command == "campaign":
            print(campaign.execute(p, a.name, a.require_quiet, a.quiet_wait))
        else:
            return single(p, a)
    finally:
        awake.terminate()
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except arms.HarnessError as e:
        sys.exit(f"FAILED: {e}")
