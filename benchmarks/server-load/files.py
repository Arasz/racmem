"""File edits by schedule, and the edit-to-searchable probe. Own process. argv: job.json."""
import json
import math
import os
import pathlib
import sys
import threading
import time
import urllib.request

import arms
import corpus


def edits(job, ops, late):
    root = pathlib.Path(job["corpus"])
    for o in ops:
        due = job["start"] + o["t"]
        time.sleep(max(0, due - time.time()))
        if o["op"] == "remove":
            (root / o["path"]).unlink()
        elif o["op"] == "rename":
            os.rename(root / o["path"], root / o["to"])
        else:
            (root / o["path"]).write_bytes(corpus.content(o["path"].rsplit(".", 1)[1], o["token"]))
        late.append(time.time() - due)


def probes(job, found, calls, last):
    """Writes two adjacent words, asks for the first and waits for the second, so an echoed query is no hit."""
    n, t = 0, job["probe_from"]
    headers = {"content-type": "application/json", "accept": "application/json, text/event-stream", "authorization": f"Bearer {job['token']}"}
    while t < job["probe_to"]:
        time.sleep(max(0, t - time.time()))
        project, a, b = n % len(job["ids"]), f"pa{n:05d}zq", f"pb{n:05d}zq"
        path = f"p{project}/d0/probe.md"
        (pathlib.Path(job["corpus"]) / path).write_bytes(corpus.content("md", f"{a} {b}"))
        last[path], start, n = b, time.time(), n + 1
        body, value = arms.body("query", {"projectId": job["ids"][project], "query": a, "sessionId": "probe", "scope": "all"}), math.inf
        while time.time() - start < 30:
            sent = time.time()
            with urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{job['port']}/mcp", body, headers), timeout=60) as r:
                raw = r.read()
            calls["error" if arms.failed(raw) else "success"] += 1
            if b.encode() in raw:
                value = time.time() - start
                break
            time.sleep(max(0, .1 - (time.time() - sent)))
        found.append([start, value])
        t = max(t + job["probe_every"], time.time())


def main(job):
    with open(job["ops"]) as f:
        ops = [o for o in map(json.loads, f) if o["op"] in ("edit", "create", "remove", "rename")]
    late, found, calls, last, errors = [], [], {"success": 0, "error": 0}, {}, []

    def guard(fn, *a):
        try:
            fn(*a)
        except Exception as e:
            errors.append(f"{fn.__name__}: {e!r}")
    threads = [threading.Thread(target=guard, args=(edits, job, ops, late)), threading.Thread(target=guard, args=(probes, job, found, calls, last))]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    arms.write_json(job["out"], {"late_max": max(late, default=0), "done": len(late), "planned": len(ops), "probes": found, "calls": calls, "last": last, "errors": errors})


if __name__ == "__main__":
    with open(sys.argv[1]) as job_file:
        main(json.load(job_file))
