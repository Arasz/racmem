"""One line per second: server CPU, memory, disk; machine busy and foreign load; bank and WAL size; every 2 s the pending rows."""
import ctypes
import json
import os
import pathlib
import re
import signal
import subprocess
import sys
import time

LIB = ctypes.CDLL("/usr/lib/libSystem.dylib")
LIB.mach_host_self.restype = ctypes.c_uint


def _scale():
    tb = (ctypes.c_uint32 * 2)()
    LIB.mach_timebase_info(ctypes.byref(tb))
    return tb[0] / tb[1] / 1e9


SCALE = _scale()


def usage(pid):
    buf = (ctypes.c_uint64 * 64)()
    if LIB.proc_pid_rusage(pid, 2, ctypes.byref(buf)) != 0:
        return None
    v = buf[2:]     # after the 16-byte uuid
    return {"cpu": (v[0] + v[1]) * SCALE, "rss": v[6], "footprint": v[7], "read": v[16], "written": v[17]}


def ticks():
    b, n = (ctypes.c_uint * 4)(), ctypes.c_uint(4)
    LIB.host_statistics(HOST, 3, b, ctypes.byref(n))
    return list(b)


HOST = LIB.mach_host_self()


def busy_between(a, b):
    d = [(y - x) % 2**32 for x, y in zip(a, b)]
    return 100 * (1 - d[2] / max(1, sum(d)))


def busy(seconds):
    a = ticks()
    time.sleep(seconds)
    return busy_between(a, ticks())


def families(harness):
    """(pids started by the harness, foreign racmem pids)."""
    rows = [x.split(None, 2) for x in subprocess.run(["ps", "-Axo", "pid=,ppid=,comm="], capture_output=True, text=True).stdout.splitlines()]
    own = {harness}
    for _ in range(6):
        own |= {int(r[0]) for r in rows if int(r[1]) in own}
    return own, {int(r[0]) for r in rows if int(r[0]) not in own and len(r) > 2 and re.search("racmem|AiRaccoon", r[2])}


def spent(pids, last):
    """CPU seconds since the last call, for pids seen in both."""
    now = {p: u["cpu"] for p in pids if (u := usage(p))}
    total = sum(v - last[p] for p, v in now.items() if p in last)
    last.clear()
    last.update(now)
    return total


def main(pid, root, out, harness):
    import bank
    run = [True]
    signal.signal(signal.SIGTERM, lambda *a: run.clear())
    c, last, n, start = bank.live(root), ticks(), 0, time.time()
    own, foreign = families(harness)
    own_cpu, foreign_cpu, at = {}, {}, time.time()
    spent(own, own_cpu)
    spent(foreign, foreign_cpu)
    with open(out, "w", buffering=1) as f:
        while run:
            n += 1
            time.sleep(max(0, start + n - time.time()))
            now, u, t = ticks(), usage(pid), time.time()
            row = {"t": t, "busy": busy_between(last, now), **(u or {})}
            share = 100 / (os.cpu_count() * max(.001, t - at))
            row["own_pct"], row["foreign_racmem_pct"] = spent(own, own_cpu) * share, spent(foreign, foreign_cpu) * share
            row["outside_pct"] = max(0.0, row["busy"] - row["own_pct"])     # everything the harness did not start
            last, at = now, t
            for k in ("db", "db-wal"):
                p = pathlib.Path(root, f"memory.{k}")
                row[k] = p.stat().st_size if p.exists() else 0
            if n % 2 == 0:
                try:
                    row["pending"], row["pending_files"], row["sig"] = bank.state(c)
                except Exception as e:      # a busy bank is data, not a sampler fault
                    row["sql_error"] = str(e)
            if n % 5 == 0:
                own, foreign = families(harness)
            f.write(json.dumps(row) + "\n")


if __name__ == "__main__":
    main(int(sys.argv[1]), sys.argv[2], sys.argv[3], int(sys.argv[4]))
