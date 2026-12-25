"""Seeded open-loop load schedule. Pure: same parameters and corpus, same bytes."""
import hashlib
import json
import random

NAMES = ("settle", "warmup", "steady", "event", "burst", "drain")
WORDS = ("lantern harbor schedule writer bucket index vector kerosene bridge signal queue parser ledger window cursor tide "
         "anchor beacon cache digest engine filter gateway handler journal kernel lease mirror network orbit packet quota").split()


def phases(p):
    out, t = {}, 0
    for n in NAMES:
        out[n] = (t, t + getattr(p, n))
        t += getattr(p, n)
    return out


def _times(rng, rate, a, b):
    t = a
    while rate > 0:
        t += rng.expovariate(rate)
        if t >= b:
            return
        yield round(t, 4)


def build(p, manifest, notes):
    """manifest: corpus files. notes: {"update": [[project, hash]], "delete": [...]} seeded in the golden bank."""
    if None in (p.query_rate, p.edit_rate, p.burst_files):
        raise ValueError("query_rate, edit_rate and burst_files must be set (ramp result or flags)")
    ph = phases(p)
    a, b = ph["warmup"][0], ph["burst"][1]
    rng = {n: random.Random(f"{p.seed}:{n}") for n in ("query", "write", "edit", "burst", "stat", "admin")}
    ops = []

    def text(r, n):
        return " ".join(r.choice(WORDS) for _ in range(n))

    def query(t):
        r = rng["query"]
        q = f"public int F{r.randrange(12)} {text(r, 2)}" if r.random() < .5 else text(r, 5)
        ops.append({"t": t, "op": "query", "project": r.randrange(p.projects), "text": q, "scope": r.choice(["all", "all", "project", "shared"])})

    for t in _times(rng["query"], p.query_rate, a, b):
        query(t)
    for t in _times(rng["query"], max(1, p.query_rate / 10), *ph["drain"]):
        query(t)

    deletes = iter(notes["delete"])
    for i, t in enumerate(_times(rng["write"], p.write_rate, a, b)):
        r, x = rng["write"], rng["write"].random()
        if x < .7:
            ops.append({"t": t, "op": "add", "project": r.randrange(p.projects), "text": note(r, f"{p.seed}-{i}")})
        elif x < .9:
            project, h = r.choice(notes["update"])
            ops.append({"t": t, "op": "update", "project": project, "hash": h, "ttl": r.randrange(90, 400)})
        else:
            try:
                project, h = next(deletes)
            except StopIteration:
                raise ValueError("the golden bank has too few deletable notes for this schedule; raise --notes") from None
            ops.append({"t": t, "op": "delete", "project": project, "hash": h})

    r = rng["edit"]
    events = [(t, False) for t in _times(r, p.edit_rate, a, ph["burst"][0])]
    events += [(round(ph["burst"][0] + i * p.burst_seconds / max(1, p.burst_files), 4), True) for i in range(p.burst_files)]
    live, touched = [m["path"] for m in manifest], set()
    for i, (t, burst) in enumerate(events):
        if burst and len(touched) >= len(live):
            raise ValueError("burst_files is larger than the corpus")
        k = r.randrange(len(live))
        while burst and live[k] in touched:
            k = r.randrange(len(live))
        path, x, o = live[k], r.random(), {"t": t, "token": f"tk{p.seed}e{i:06d}zq"}
        if burst:
            o["burst"] = True
        stem, ext = path.rsplit(".", 1)
        if x < .7:
            o.update(op="edit", path=path)
        elif x < .8:
            o.update(op="create", path=f"{path.rsplit('/', 1)[0]}/new{p.seed}_{i}.{ext}")
            live.append(o["path"])
        elif x < .9:
            o.update(op="remove", path=path)
        else:
            o.update(op="rename", path=path, to=f"{stem.split('_mv')[0]}_mv{p.seed}_{i}.{ext}")
            live.append(o["to"])
        if o["op"] in ("remove", "rename"):
            live[k] = live[-1]
            live.pop()
        touched.add(o.get("to", o["path"]))
        ops.append(o)

    for i, t in enumerate(_times(rng["stat"], p.stat_rate, a, b)):
        ops.append({"t": t, "op": ("statistics", "watch_status")[i % 2], "project": rng["stat"].randrange(p.projects)})
    for i, t in enumerate(_times(rng["admin"], p.admin_per_min / 60, a, b)):
        ops.append({"t": t, "op": ("ingest", "workspace")[i % 2], "project": rng["admin"].randrange(p.projects)})

    ops.sort(key=lambda o: o["t"])
    for i, o in enumerate(ops):
        o["id"] = i
    return ops


def note(rng, label):
    """A note the extraction can score: durable wording, a date and two measurements."""
    words = " ".join(rng.choice(WORDS) for _ in range(12))
    return (f"Decision {label}: always keep the {words} path behind one writer. Measured {rng.randrange(20, 900)} ms and "
            f"{rng.randrange(20, 900)} MB on 2026-0{rng.randrange(1, 9)}-1{rng.randrange(10)}; the {rng.choice(WORDS)} must never bypass the {rng.choice(WORDS)}.")


def digest(ops):
    return hashlib.sha256("\n".join(json.dumps(o, sort_keys=True) for o in ops).encode()).hexdigest()
