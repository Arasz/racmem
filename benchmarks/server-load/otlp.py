"""OTLP http/protobuf receiver (own process, raw bodies to disk) and decoder."""
import collections
import http.server
import pathlib
import signal
import struct
import sys
import threading


def fields(b):
    i, n = 0, len(b)

    def varint():
        nonlocal i
        r = k = 0
        while True:
            c = b[i]
            i += 1
            r |= (c & 127) << k
            k += 7
            if c < 128:
                return r
    while i < n:
        t = varint()
        w = t & 7
        if w == 0:
            yield t >> 3, varint()
        elif w == 1:
            yield t >> 3, b[i:i + 8]
            i += 8
        elif w == 5:
            yield t >> 3, b[i:i + 4]
            i += 4
        else:
            size = varint()
            yield t >> 3, b[i:i + size]
            i += size


def sub(b, *path):
    if not path:
        yield b
        return
    for k, x in fields(b):
        if k == path[0]:
            yield from sub(x, *path[1:])


def attrs(b, no):
    out = {}
    for a in sub(b, no):
        d = dict(fields(a))
        for k, v in fields(d.get(2, b"")):
            out[d[1].decode()] = v.decode(errors="replace") if k == 1 else v
    return out


def _scopes(body, instances):
    for res in sub(body, 1):
        rid = "?"
        for r in sub(res, 1):
            rid = attrs(r, 1).get("service.instance.id", "?")
        instances.add(rid)
        for scope in sub(res, 2):
            yield rid, next(sub(scope, 1, 1), b"").decode(), scope


def summarise(bodies):
    """Tool calls per (tool, result) from spans and from the counter, instance ids, runtime sums, background passes."""
    spans, background, last, instances = collections.Counter(), collections.Counter(), {}, set()
    for path, body in bodies:
        for rid, scope, blob in _scopes(body, instances):
            if path == "/v1/traces" and scope.startswith("AiRaccoon"):
                for s in sub(blob, 2):
                    name, a = next(sub(s, 5), b"").decode(), attrs(s, 9)
                    if name.startswith("tools/call "):
                        spans[(a.get("tool", name[11:]), a.get("result"))] += 1
                    else:
                        background[(name, a.get("result"))] += 1
            elif path == "/v1/metrics":
                for m in sub(blob, 2):
                    name = next(sub(m, 1)).decode()
                    for pt in sub(m, 7, 1):
                        f = dict(fields(pt))
                        value = struct.unpack("<q", f[6])[0] if 6 in f else struct.unpack("<d", f[4])[0] if 4 in f else 0
                        last[(rid, name, tuple(sorted((k, str(v)) for k, v in attrs(pt, 7).items())))] = value
    counters, runtime = collections.Counter(), collections.Counter()
    for (_, name, a), v in last.items():
        if name == "ai_raccoon.tool.invocations":
            counters[(dict(a).get("tool"), dict(a).get("result"))] += v
        elif name.startswith("dotnet."):
            runtime[name] += v
    return {"spans": dict(spans), "counters": dict(counters), "instances": instances, "runtime": dict(runtime),
            "background": {f"{k[0]}/{k[1]}": v for k, v in background.items()}}


def read(file):
    data = pathlib.Path(file).read_bytes()
    i = 0
    while i < len(data):
        a, b = struct.unpack_from("<II", data, i)
        yield data[i + 8:i + 8 + a].decode(), data[i + 8 + a:i + 8 + a + b]
        i += 8 + a + b


def serve(port, file):
    lock, out = threading.Lock(), open(file, "ab")

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self):
            body, path = self.rfile.read(int(self.headers["content-length"])), self.path.encode()
            with lock:
                out.write(struct.pack("<II", len(path), len(body)) + path + body)
                out.flush()
            self.send_response(200)
            self.send_header("content-type", "application/x-protobuf")
            self.send_header("content-length", "0")
            self.end_headers()

        def log_message(self, *a):
            pass
    signal.signal(signal.SIGTERM, lambda *a: sys.exit(0))
    http.server.ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()


if __name__ == "__main__":
    serve(int(sys.argv[1]), sys.argv[2])
