"""Telemetry gate: client calls = spans = counter, per (tool, result)."""


def reconcile(client, spans, counters, instances, known):
    problems = []
    if not client:
        problems.append("no call was sent, so nothing is proven")
    if len(instances) != 1:
        problems.append(f"expected one service.instance.id, saw {sorted(instances)}")
    if instances & known:
        problems.append(f"service.instance.id seen in an earlier run: {sorted(instances & known)}")
    for name, got in (("spans", spans), ("counter", counters)):
        for key in sorted(set(client) | set(got)):
            if client.get(key, 0) != got.get(key, 0):
                problems.append(f"{name} {key[0]}/{key[1]}: client {client.get(key, 0)}, received {got.get(key, 0)}")
    return problems
