"""Pure pre- and postflight decisions."""


def quiet(samples, limit, window=10):
    """Every full window of 1 s busy samples averages below the limit."""
    if len(samples) < window:
        return False
    return all(sum(samples[i:i + window]) / window < limit for i in range(len(samples) - window + 1))


def migration_done(row):
    """row = (finished_at,) of model_migration, or None when there is no migration."""
    return row is None or row[0] is not None


def drained_at(samples, start, stable):
    """samples: (time, pending, state). First moment after which pending stays 0 and state is constant for `stable` s."""
    s = [x for x in samples if x[0] >= start]
    if not s or s[-1][1] != 0:
        return None
    i = len(s) - 1
    while i > 0 and s[i - 1][1] == 0 and s[i - 1][2] == s[-1][2]:
        i -= 1
    return s[i][0] if s[-1][0] - s[i][0] >= stable else None


def bank_matches(expected, stored):
    """expected: path -> last token, None = must not be stored. stored: path -> all stored text."""
    out = []
    for path, token in expected.items():
        text = stored.get(path)
        if token is None:
            if text is not None:
                out.append(f"unsupported file stored: {path}")
        elif text is None:
            out.append(f"missing: {path}")
        elif token not in text:
            out.append(f"stale: {path} lacks {token}")
    out += [f"deleted file still stored: {p}" for p in stored if p not in expected]
    return out
