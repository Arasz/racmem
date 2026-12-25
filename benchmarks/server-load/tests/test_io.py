import pathlib, struct, sys, unittest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import corpus, otlp, serverlog  # noqa: E402


def field(n, v):
    if isinstance(v, bytes):
        return bytes([n << 3 | 2]) + varint(len(v)) + v
    return bytes([n << 3]) + varint(v)


def varint(v):
    out = b""
    while True:
        out += bytes([v & 127 | (128 if v > 127 else 0)])
        v >>= 7
        if not v:
            return out


def attr(k, v):
    return field(1, k.encode()) + field(2, field(1, v.encode()))


RES = field(1, field(1, attr("service.instance.id", "i1")))
SCOPE = field(1, field(1, b"AiRaccoon.MemoryTools"))


def span(tool, result):
    return field(2, field(5, b"tools/call " + tool.encode()) + field(9, attr("tool", tool)) + field(9, attr("result", result)))


def metric(tool, result, value):
    point = field(7, attr("tool", tool)) + field(7, attr("result", result)) + bytes([6 << 3 | 1]) + struct.pack("<q", value)
    return field(2, field(1, b"ai_raccoon.tool.invocations") + field(7, field(1, point)))


class Otlp(unittest.TestCase):
    def test_spans_counters_instances(self):
        t = field(1, RES + field(2, SCOPE + span("query", "success") + span("query", "success") + span("query", "error")))
        m = lambda a, b: field(1, RES + field(2, SCOPE + metric("query", "success", a) + metric("query", "error", b)))
        got = otlp.summarise([("/v1/traces", t), ("/v1/metrics", m(1, 1)), ("/v1/metrics", m(2, 1))]) or {}
        want = {("query", "success"): 2, ("query", "error"): 1}
        self.assertEqual(got.get("spans"), want)
        self.assertEqual(got.get("counters"), want)   # cumulative: last value, not the sum
        self.assertEqual(got.get("instances"), {"i1"})


class FinalState(unittest.TestCase):
    def test_replay(self):
        man = [{"path": "a.md", "token": "t0", "stored": True}, {"path": "b.bin", "token": "t1", "stored": False}, {"path": "c.cs", "token": "t2", "stored": True}, {"path": "d.md", "token": "t3", "stored": True}]
        ops = [{"op": "edit", "path": "a.md", "token": "n1"}, {"op": "edit", "path": "b.bin", "token": "n2"}, {"op": "remove", "path": "c.cs", "token": "x"},
               {"op": "rename", "path": "a.md", "to": "a_mv1.md", "token": "x"}, {"op": "create", "path": "new.py", "token": "n3"}, {"op": "query"}]
        self.assertEqual(corpus.final_state(man, ops), {"a_mv1.md": "n1", "b.bin": None, "new.py": "n3", "d.md": "t3"})

    def test_content_is_seeded_and_token_is_a_word(self):
        for ext in ("md", "cs", "ts", "py", "json", "txt", "yaml"):
            self.assertEqual(corpus.content(ext, "tk1zq"), corpus.content(ext, "tk1zq"))
            self.assertRegex((corpus.content(ext, "tk1zq") or b"").decode(), r"(?<![\w-])tk1zq(?![\w-])")


LOG = """10.0\tinfo: AiRaccoon.Infrastructure.Maintenance.MaintenanceJobRunner[525]
10.0\t      ai-raccoon: maintenance job 'compact the bank' (vacuum) ran in 2,000 ms
12.0\tinfo: X.WalCheckpointJob[510]
12.0\t      Bank WAL checkpoint complete
13.0\tinfo: X.EmbeddingService[2]
13.0\t      Embedding session created: intra-op threads 5 (halved-core default), execution provider WebGPU
"""


class ServerLog(unittest.TestCase):
    def test_events_jobs_provider(self):
        ev = serverlog.events(LOG.splitlines()) or []
        self.assertEqual([(e["t"], e["id"]) for e in ev], [(10.0, 525), (12.0, 510), (13.0, 2)])
        self.assertEqual(serverlog.jobs(ev), [("vacuum", 8.0, 10.0), ("wal-checkpoint", 12.0, 12.0)])
        self.assertEqual(serverlog.providers(ev), {"WebGPU"})

    def test_checkpoint_counted_once_when_both_lines_exist(self):
        both = LOG + "12.1\tinfo: R[525]\n12.1\t      ai-raccoon: maintenance job 'c' (wal-checkpoint) ran in 1 ms\n"
        self.assertEqual(len([j for j in serverlog.jobs(serverlog.events(both.splitlines()) or []) or [1, 2] if j != 1 and j != 2 and j[0] == "wal-checkpoint"]), 1)

    def test_split_latency(self):
        rows = [(5.0, 1), (8.5, 100), (20.0, 2)]
        self.assertEqual(serverlog.split(rows, [("vacuum", 8.0, 10.0)], 5), ([(8.5, 100)], [(5.0, 1), (20.0, 2)]))


if __name__ == "__main__":
    unittest.main()
