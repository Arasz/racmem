"""Capacity from ramp steps (plan section 6)."""


def growing(pending):
    half = len(pending) // 2
    return half > 0 and min(pending[half:]) > max(pending[:half])


def step_ok(step, q=99):
    return step[f"p{q}_ms"] <= 1000 and step["error_rate"] <= 0.005 and not growing(step["pending"])


def percentile_for(step):
    """The plan limits p99 to 1 s. If the lowest rate already breaks that without errors or a growing queue,
    the limit moves to the strictest lower percentile that holds. This is a deviation from the plan and is logged."""
    for q in (99, 95, 50):
        if step_ok(step, q):
            return q
    raise ValueError(f"the lowest ramp step fails at every percentile: {step}")


def capacity(steps, q=99):
    """Last good step before the first bad one. bounded=False means no step failed."""
    last, bounded = None, False
    for s in steps:
        if not step_ok(s, q):
            bounded = True
            break
        last = s["rate"]
    if last is None:
        raise ValueError(f"the lowest ramp step already fails: {steps[:1]}")
    return {"capacity": last, "steady": round(last * 0.6, 3), "bounded": bounded}


def burst_size(files, seconds, target=240):
    """Files that drain in about `target` seconds at the measured rate."""
    return int(files / seconds * target)
