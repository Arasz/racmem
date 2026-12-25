"""Golden bank: built once with the first arm, opened once in each arm, cloned per run."""
import hashlib
import json
import random
import shutil
import subprocess
import time

import arms
import bank
import checks
import corpus
import gate
import schedule
from arms import need


def ids(p):
    return [f"11111111-2222-4333-8444-{i:012d}" for i in range(p.projects)]


def home(p):
    return arms.WORK / "golden" / p.golden_key()


def clone(src, dst):
    shutil.rmtree(dst, ignore_errors=True)
    dst.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(["cp", "-cRp", str(src), str(dst)], check=True)


def checksum(root):
    with open(root / "memory.db", "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def load(p, arm):
    """Golden description of one arm; fails when it is missing or changed."""
    f = home(p) / f"a{arm}.json"
    need(f.exists(), f"no golden bank {p.golden_key()} for arm {arm}; run: bench.py golden")
    g = json.loads(f.read_text())
    need(g["install"] == arms.config(arm)["hash"], f"arm {arm} was replaced after its golden bank was made; delete {f} and rerun")
    need(g["checksum"] == checksum(home(p) / f"a{arm}"), f"golden bank of arm {arm} changed")
    return g


def expected(manifest, projects, ops=(), last=None):
    """Final file state including the probe files."""
    out = corpus.final_state(manifest, ops)
    for a in range(projects):
        out[f"p{a}/d0/probe.md"] = (last or {}).get(f"p{a}/d0/probe.md", f"probe{a}start")
    return out


def build(p):
    """Corpus and bank from the first arm. Skipped when finished before."""
    h = home(p)
    if (h / "golden.json").exists():
        return
    shutil.rmtree(h, ignore_errors=True)
    (h / "build").mkdir(parents=True)
    began, live, projects, r, first = time.time(), h / "corpus", ids(p), random.Random(f"{p.seed}:notes"), p.arm_list()[0]
    live.mkdir()
    manifest = corpus.generate(live, p)
    root = h / "build/root"
    s = arms.Server(first, root, h / "build")
    try:
        gate.configure(s, [(f"p{i}", x) for i, x in enumerate(projects)], live, p.device)
        bank.wait_drained(root, 5, 300, s)
        s.stop()
    finally:
        s.kill()
    s = arms.Server(first, root, h / "build")       # timers read their interval at start
    notes, sweep = {"update": [], "delete": []}, []
    try:
        c = arms.Client(s)
        for i, x in enumerate(projects):
            for d in range(p.folders):
                c.must("add_watch", projectId=x, path=str(live / f"p{i}/d{d}"))
        bank.wait_drained(root, p.stable, 10800, s)
        for _ in range(6):      # top up to the wanted size
            size = (root / "memory.db").stat().st_size / 1e6
            more = corpus.missing_files(p.bank_mb, size, corpus.EMPTY_MB, len(manifest)) if size > corpus.EMPTY_MB + 5 else 0
            if not more:
                break
            corpus.add_files(live, p, manifest, more)
            bank.wait_drained(root, p.stable, 10800, s)
        files_done = time.time() - began
        for n in range(p.notes + p.sweep_notes):
            i = n % p.projects
            got = c.must("add_memory", projectId=projects[i], content=schedule.note(r, f"seed-{n}"))["hash"]
            if n >= p.notes:
                sweep.append(got)
            else:
                notes["delete" if n // p.projects % 5 < 3 else "update"].append([i, got])
        bank.wait_drained(root, p.stable, 3600, s)
        proposal = c.must("trigger_maintenance", action="memory_sharing", projectIds=[projects[0]], mode="propose", limit=10)
        s.stop()
    finally:
        s.kill()
    clone(live, h / "corpus.orig")
    old = int(time.time()) - 400 * 86400
    bank.edit(root, [("UPDATE entries SET created_at=?, updated_at=?, rating=0.05, ttl_days=1 WHERE hash=? AND entry_type='memory'", (old, old, x)) for x in sweep])
    arms.write_json(h / "manifest.json", manifest)
    arms.write_json(h / "notes.json", notes)
    arms.write_json(h / "golden.json", {"params": p.dict(), "files": len(manifest), "files_seconds": round(files_done, 1), "seconds": round(time.time() - began, 1),
                                        "bank_mb": round((root / "memory.db").stat().st_size / 1e6, 1), "extraction_proposal": str(proposal)[:600]})


def open_in(p, arm):
    """One golden root per arm: all start-up jobs done, nothing pending, content checked."""
    h, folder = home(p), home(p) / f"open-a{arm}"
    f = h / f"a{arm}.json"
    if f.exists() and json.loads(f.read_text())["install"] == arms.config(arm)["hash"]:
        return
    shutil.rmtree(folder, ignore_errors=True)
    folder.mkdir()
    clone(h / "corpus.orig", h / "corpus")
    clone(h / "build/root", h / f"a{arm}")
    began, s = time.time(), arms.Server(arm, h / f"a{arm}", folder)
    try:
        bank.wait_drained(h / f"a{arm}", p.stable, 3600, s)
        time.sleep(max(0, 60 - (time.time() - began)))      # first maintenance pass
        bank.wait_drained(h / f"a{arm}", p.stable, 3600, s)
        s.stop()
    finally:
        s.kill()
    c = bank.final(h / f"a{arm}")
    wrong = checks.bank_matches(expected(json.loads((h / "manifest.json").read_text()), p.projects), bank.stored_files(c, str(h / "corpus")))
    c.close()
    need(not wrong, f"golden bank of arm {arm} does not match the corpus: {len(wrong)} problems, {wrong[:5]}")
    arms.write_json(f, {"checksum": checksum(h / f"a{arm}"), "install": arms.config(arm)["hash"], "bank_mb": round((h / f"a{arm}/memory.db").stat().st_size / 1e6, 1)})


def ensure(p, arm_list):
    build(p)
    for arm in arm_list:
        open_in(p, arm)
