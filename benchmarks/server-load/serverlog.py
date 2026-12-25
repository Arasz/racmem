"""Reads the time-stamped server console log."""
import re

HEAD = re.compile(r"^(?:trce|dbug|info|warn|fail|crit): (.+)\[(-?\d+)\]$")
JOB = re.compile(r"\(([\w-]+)\) ran in ([\d,.]+) ms")


def events(lines):
    out = []
    for line in lines:
        t, _, text = line.rstrip("\n").partition("\t")
        m = HEAD.match(text)
        if m:
            out.append({"t": float(t), "level": text[:4], "category": m[1], "id": int(m[2]), "text": ""})
        elif out and text.startswith("      "):
            out[-1]["text"] += text.strip() + "\n"
    return out


def jobs(evs):
    """(name, start, end). Checkpoint and extraction are found by event id, which is the same in all arms."""
    out = []
    for e in evs:
        if e["id"] == 525:
            m = JOB.search(e["text"])
            if m and m[1] != "wal-checkpoint":
                out.append((m[1], e["t"] - float(m[2].replace(",", "")) / 1000, e["t"]))
        elif e["id"] in (510, 504, 534):
            out.append(({510: "wal-checkpoint", 504: "extraction", 534: "sweep"}[e["id"]], e["t"], e["t"]))
    return out


def providers(evs):
    return {m[1] for e in evs for m in [re.search(r"execution provider (\w+)", e["text"])] if m}


def split(rows, job_list, pad):
    """rows: (time, value). Inside = within a job, or within `pad` seconds of its start."""
    wins = [(a, max(b, a + pad)) for _, a, b in job_list]
    inside, outside = [], []
    for r in rows:
        (inside if any(a <= r[0] <= b for a, b in wins) else outside).append(r)
    return inside, outside
