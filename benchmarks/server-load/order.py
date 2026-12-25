"""Campaign order and resume."""
import random


def steps(profile, repeats, seed, arms=(1, 2, 3)):
    """Baseline first, each arm once per block and per position. The seed picks one of the two rotations."""
    base = random.Random(f"order:{seed}").choice([tuple(arms), (arms[0], *reversed(arms[1:]))])
    n = len(base)
    out = [{"id": f"core-r{r + 1}-a{base[(r + i) % n]}", "kind": "core", "arm": base[(r + i) % n]}
           for r in range(repeats) for i in range(n)]
    if profile == "full":
        for kind, arms in (("sweep", base), ("profile", base), ("logbuffer", [a for a in base if a != arms[0]])):
            out += [{"id": f"{kind}-a{a}", "kind": kind, "arm": a} for a in arms]
    return out


def remaining(plan, results, max_tries, strict=True):
    """results: step id -> list of valid flags. A step with max_tries invalid runs raises, or is skipped when not strict."""
    out = []
    for s in plan:
        tries = results.get(s["id"], [])
        if any(tries):
            continue
        if len(tries) >= max_tries and not strict:
            continue
        if len(tries) >= max_tries:
            raise RuntimeError(f"{s['id']}: {len(tries)} invalid runs, no valid one. Lower the load for all arms or fix the cause.")
        out.append(s)
    return out


def check_resume(stored, current):
    if stored != current:
        raise RuntimeError(f"parameters differ from the started campaign ({stored} != {current}); use the same ones or a new --name")
