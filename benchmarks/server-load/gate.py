"""Telemetry gate for one arm: known calls in, the same numbers out; red when the receiver is dead."""
import json
import os
import shutil
import sqlite3
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor

import arms
import bank
import otlp
import reconcile
import sampler
import serverlog
from arms import need

PROJECT = "11111111-2222-4333-8444-000000000000"


def configure(server, projects, corpus, device):
    for name, pid in projects:
        server.cli("project", "id", "register", pid, "--name", name)
        server.cli("settings", "security", "scope", "add", pid, str(corpus))
        server.cli("settings", "security", "access", "set", pid, "full")
    for verb in ("settings watch enable * true", f"settings model device {device}", "model embedding set local", "model code set default",
                 "settings maintenance store vacuum-interval 1", "settings maintenance store interval 5", "settings maintenance memory enable true",
                 "settings maintenance memory interval 5", "settings maintenance sweep interval-hours 1"):
        server.cli(*verb.split())


def telemetry(file, calls, known):
    s = otlp.summarise(otlp.read(file))
    return s, reconcile.reconcile(calls, s["spans"], s["counters"], s["instances"], known)


def known_calls(client, kill=None):
    """200 queries (parallel), 50 writes, 7 refused calls."""
    def query(i):
        return client.call("query", projectId=PROJECT, query=f"lighthouse {i}", sessionId="bench", scope="all")
    with ThreadPoolExecutor(1) as one:      # one thread: the client counter is not locked
        list(one.map(query, range(100)))
        if kill:
            kill()
        list(one.map(query, range(100, 200)))
    for i in range(50):
        client.must("add_memory", projectId=PROJECT, content=f"Decision {i}: the lantern uses kerosene variant {i * 7919}.")
    for i in range(7):
        ok, _ = client.call("query", projectId=f"not-registered-{i}", query="x", sessionId="bench")
        need(not ok, "an unregistered project was accepted")


def events(c, wanted):
    return [r[0] for r in c.execute("SELECT message FROM log_entries WHERE event_id=?", (wanted,))]


def path(arm, p):
    return arms.WORK / f"gate/{p.device}/a{arm}"


def passed(arm, p):
    f = path(arm, p) / "gate.json"
    return f.exists() and json.loads(f.read_text()).get("install") == arms.config(arm)["hash"]


def require(arm, p):
    need(passed(arm, p), f"the telemetry gate has not passed for arm {arm} on device {p.device}; run: bench.py gate --arm {arm}")


def run_gate(arm, p):
    folder = path(arm, p)
    arms.check_install(arm)
    shutil.rmtree(folder, ignore_errors=True)
    corpus, root, done = folder / "corpus", folder / "root", {}
    corpus.mkdir(parents=True)
    (corpus / "a.md").write_text("# Alpha\n\nlighthouse keeping notes.\n")

    s = arms.Server(arm, root, folder)
    try:
        configure(s, [("gate", PROJECT)], corpus, p.device)
        bank.wait_drained(root, 5, 180, s)
        arms.Client(s).must("add_watch", projectId=PROJECT, path=str(corpus))
        bank.wait_drained(root, 5, 60, s)
        s.stop()
    finally:
        s.kill()
    bank.edit(root, [bank.setting("logs.buffer-capacity.global", 10)])

    def lifetime(name, kill_receiver):
        sub = folder / name
        sub.mkdir()
        rx = arms.Receiver(sub)
        s = arms.Server(arm, root, sub, rx.port)
        try:
            c = arms.Client(s)
            known_calls(c, rx.stop if kill_receiver else None)
            if not kill_receiver:
                extra_checks(s, c)
            s.stop()
        finally:
            s.kill()
            rx.stop()
        summary, problems = telemetry(rx.file, c.calls, set(arms.ledger()["instances"]))
        arms.remember("instances", summary["instances"])
        return c.calls, summary, problems

    def extra_checks(s, c):
        ps = subprocess.run(["ps", "-o", "rss=,time=", "-p", str(s.p.pid)], capture_output=True, text=True).stdout.split()
        u = sampler.usage(s.p.pid)
        parts = [float(x) for x in ps[1].split(":")]
        cpu = sum(v * 60 ** i for i, v in enumerate(reversed(parts)))
        need(abs(u["cpu"] - cpu) <= max(.05, .02 * cpu), f"sampler CPU {u['cpu']:.2f} s, ps {cpu} s")
        need(abs(u["rss"] / 1024 - int(ps[0])) <= .02 * int(ps[0]), f"sampler RSS {u['rss'] // 1024} KB, ps {ps[0]} KB")
        done["sampler"] = f"cpu {u['cpu']:.2f}/{cpu:.2f} s, rss {u['rss'] // 1024}/{ps[0]} KB"
        lock = sqlite3.connect(root / "memory.db", timeout=5, isolation_level=None)
        lock.execute("BEGIN IMMEDIATE")
        ok, text = c.call("add_memory", projectId=PROJECT, content="write under an external lock")
        lock.execute("ROLLBACK")
        lock.close()
        need(not ok and "bank-busy" in text, f"no bank-busy under an external lock: {text[:200]}")
        for i in range(100):
            f = corpus / f"unreadable{i}.md"
            f.write_text("x")
            os.chmod(f, 0)
        time.sleep(40)      # one log flush interval (30 s) plus the digests

    try:
        calls, summary, problems = lifetime("green", False)
        need(not problems, f"arm {arm}: telemetry does not reconcile: {problems}")
        c = bank.final(root)
        need(events(c, 304), "no event 304 for an unreadable file")
        need(any("bank-busy" in m for m in events(c, 911)), "no event 911 for the locked write")
        done["dropped"] = c.execute("SELECT sum(value) FROM metrics WHERE name='logs.dropped'").fetchone()[0]
        c.close()
        need((done["dropped"] or 0) > 0, "100 warnings into a 10-row buffer gave no logs.dropped")
        with open(folder / "server.log") as a, open(folder / "green/server.log") as b:
            provider = serverlog.providers(serverlog.events([*a, *b]))
        need(provider == {p.expected_provider or arms.PROVIDERS.get(p.device)}, f"provider {provider}")
        _, _, red = lifetime("red", True)
        need(red, "the gate stayed green with a dead receiver")
    finally:
        for f in corpus.glob("unreadable*"):
            os.chmod(f, 0o644)
    report = {"arm": arm, "install": arms.config(arm)["hash"], "calls": {"/".join(k): v for k, v in calls.items()}, "spans": sum(summary["spans"].values()),
              "counters": sum(summary["counters"].values()), "provider": sorted(provider), "red_with_dead_receiver": red[:3], **done}
    arms.write_json(folder / "gate.json", report)
    return report
