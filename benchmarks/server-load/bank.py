"""SQL on a bank: short read-only reads while live, edits only while no server runs."""
import pathlib
import sqlite3
import time

import checks
from arms import need


def live(root):
    return sqlite3.connect(f"file:{root}/memory.db?mode=ro", uri=True, timeout=1, isolation_level=None)


def final(root):
    wal = pathlib.Path(root, "memory.db-wal")
    need(not wal.exists() or wal.stat().st_size == 0, f"{wal} is not empty after shutdown")
    return sqlite3.connect(f"file:{root}/memory.db?immutable=1", uri=True)


def edit(root, statements):
    """The caller guarantees that no server has this root open."""
    c = sqlite3.connect(pathlib.Path(root, "memory.db"), timeout=5)
    with c:
        for sql, args in statements:
            c.execute(sql, args)
    c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    c.close()


def setting(key, value):
    return ("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))


def state(c):
    """(all pending rows, pending file rows, newest file rows). Notes are kept apart: note writes go on during the burst."""
    def one(sql):
        return (c.execute(sql).fetchone() or (0,))[0]
    pending = one("SELECT count(*) FROM entries WHERE embed_state='pending'")
    files = one("SELECT count(*) FROM entries WHERE embed_state='pending' AND entry_type='file'")
    code = one("SELECT count(*) FROM code_entries WHERE embed_state='pending'")
    newest = [one("SELECT id FROM entries WHERE entry_type='file' ORDER BY id DESC LIMIT 1"), one("SELECT max(id) FROM code_entries")]
    return pending + code, files + code, newest


def vacuum_now(root):
    """Makes VACUUM due on a live bench bank with one short ledger write: the setting knows only whole days."""
    c = sqlite3.connect(pathlib.Path(root, "memory.db"), timeout=5, isolation_level=None)
    c.execute("UPDATE maintenance_jobs SET last_run_at=? WHERE name='vacuum'", (int(time.time()) - 86400,))
    c.close()


def migrated(c):
    return checks.migration_done(c.execute("SELECT finished_at FROM model_migration WHERE id=1").fetchone())


def wait_drained(root, stable, limit, server):
    c, start, samples = live(root), time.time(), []
    while time.time() - start < limit:
        need(server.p.poll() is None, "server died while draining")
        pending, _, sig = state(c)
        samples.append((time.time() - start, pending, sig))
        if migrated(c) and checks.drained_at(samples, 0, stable) is not None:
            c.close()
            return samples
        time.sleep(1)
    raise RuntimeError(f"not drained in {limit} s, pending {samples[-1][1]}")


def stored_files(c, prefix):
    """Stored text per file, relative to prefix. Shared-tier copies are left out."""
    out = {}
    for sql in ("SELECT source_file, value FROM entries WHERE entry_type='file' AND scope='project'", "SELECT source_file, value FROM code_entries"):
        for path, value in c.execute(sql):
            if path.startswith(prefix):
                out.setdefault(path[len(prefix):].lstrip("/"), []).append(value)
    return {k: "\n".join(v) for k, v in out.items()}
