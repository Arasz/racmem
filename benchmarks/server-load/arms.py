"""Installed arms, server lifetime, identity checks, CLI verbs and a small MCP client."""
import hashlib
import json
import os
import pathlib
import signal
import socket
import subprocess
import sys
import time
import urllib.request

HERE = pathlib.Path(__file__).resolve().parent
BENCH = HERE.parent
WORK = HERE / "work"
CONFIG = HERE / "arms.json"
PROVIDERS = {"gpu": "WebGPU", "cpu": "CPU", "coreml": "CoreML", "mlx": "MLX"}   # only gpu was seen in a log
USER_PORT = 7721
USER_BANK = str(pathlib.Path.home() / ".ai-raccoon")


class HarnessError(RuntimeError):
    pass


def need(ok, message):
    if not ok:
        raise HarnessError(message)


def config(arm):
    all_ = json.loads(CONFIG.read_text())
    need(str(arm) in all_, f"arm {arm} is not in {CONFIG}; add it with: bench.py pack")
    return all_[str(arm)]


def install_hash(folder):
    root, h = BENCH / "arms" / folder, hashlib.sha256()
    for f in sorted(x for x in root.rglob("*") if x.is_file() and not x.is_symlink()):
        with open(f, "rb") as s:
            h.update(f"{f.relative_to(root)} {hashlib.file_digest(s, 'sha256').hexdigest()}\n".encode())
    return h.hexdigest()


def check_install(arm):
    c = config(arm)
    need(c["hash"] == install_hash(c["folder"]), f"arm {arm}: the installed files changed")


def write_json(path, data):
    tmp = pathlib.Path(f"{path}.tmp")
    tmp.write_text(json.dumps(data, indent=1, default=str))
    os.replace(tmp, path)


def ledger():
    f = WORK / "ledger.json"
    return json.loads(f.read_text()) if f.exists() else {"ports": [], "instances": []}


def remember(kind, values):
    d = ledger()
    d[kind] = sorted(set(d[kind]) | set(values))
    write_json(WORK / "ledger.json", d)


def listeners(port):
    r = subprocess.run(["lsof", "-nP", f"-iTCP:{port}", "-sTCP:LISTEN", "-t"], capture_output=True, text=True)
    return [int(x) for x in r.stdout.split()]


def new_port():
    """A free port no earlier run of this harness used."""
    used = set(ledger()["ports"]) | {USER_PORT}
    for _ in range(200):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        if port not in used and not listeners(port):
            remember("ports", [port])
            return port
    raise HarnessError("no unused port found")


def clean_env(**extra):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("AIRACCOON_", "OTEL_"))}
    return {**env, **extra}


def stop_process(p, seconds=60):
    if p.poll() is None:
        p.send_signal(signal.SIGTERM)
    return p.wait(seconds)


class Receiver:
    def __init__(self, folder):
        self.port, self.file = new_port(), pathlib.Path(folder) / "otlp.bin"
        self.file.touch()
        self.p = subprocess.Popen([sys.executable, str(HERE / "otlp.py"), str(self.port), str(self.file)], cwd=folder)
        for _ in range(100):
            if listeners(self.port) == [self.p.pid]:
                return
            time.sleep(.05)
        raise HarnessError("the OTLP receiver did not start")

    def stop(self):
        stop_process(self.p, 10)


class Server:
    """One server lifetime. Only this child process is ever signalled."""

    def __init__(self, arm, root, folder, otlp_port=None):
        self.arm, self.root, self.folder = arm, pathlib.Path(root).resolve(), pathlib.Path(folder).resolve()
        need(WORK in self.root.parents, f"data root {self.root} is outside the work folder")
        self.port = new_port()
        self.base = [str(BENCH / "arms" / config(arm)["folder"] / "racmem"), "--data-root", str(self.root), "--port", str(self.port)]
        env = clean_env()
        if otlp_port:
            env.update(OTEL_EXPORTER_OTLP_ENDPOINT=f"http://127.0.0.1:{otlp_port}", OTEL_EXPORTER_OTLP_PROTOCOL="http/protobuf",
                       OTEL_METRIC_EXPORT_INTERVAL="5000", OTEL_BSP_MAX_QUEUE_SIZE="65536", OTEL_BSP_SCHEDULE_DELAY="1000")
        self.log = self.folder / "server.log"
        self.started = time.time()
        self.p = subprocess.Popen(self.base + ["--log-level", "information", "serve", "--idle-timeout", "0"], cwd=self.folder, env=env,
                                  stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.stamp = subprocess.Popen([sys.executable, str(HERE / "stamp.py"), str(self.log)], stdin=self.p.stdout)
        self.p.stdout.close()
        try:
            self._wait_up()
            self.assert_identity()
        except BaseException:
            self.kill()
            raise

    def _wait_up(self):
        for _ in range(600):
            need(self.p.poll() is None, f"arm {self.arm} exited with {self.p.returncode}, see {self.log}")
            try:
                self.observability()
                return
            except OSError:
                time.sleep(.1)
        raise HarnessError(f"arm {self.arm} did not answer in 60 s")

    def observability(self):
        with urllib.request.urlopen(f"http://127.0.0.1:{self.port}/observability", timeout=5) as r:
            return json.load(r)

    def assert_identity(self):
        need(self.p.poll() is None, f"server exited with {self.p.returncode}")
        o = self.observability()
        need(o["pid"] == self.p.pid, f"pid {o['pid']} answers on port {self.port}, expected {self.p.pid}")
        want = config(self.arm)["version"]
        need(o["version"].startswith(want), f"version {o['version']}, expected {want}")
        need(listeners(self.port) == [self.p.pid], f"foreign listener on port {self.port}")
        names = subprocess.run(["lsof", "-p", str(self.p.pid), "-Fn"], capture_output=True, text=True).stdout.splitlines()
        need(f"n{self.root}/memory.db" in names, f"the server did not open {self.root}/memory.db")
        need(not any(n.startswith("n" + USER_BANK) for n in names), "the server opened a file in the user's data root")
        return {"pid": o["pid"], "version": o["version"], "port": self.port, "data_root": str(self.root)}

    def cli(self, *verb):
        """CLI verbs only while this server is up: otherwise the verb would start a server of its own."""
        need(self.p.poll() is None, "no CLI verb without the harness server")
        r = subprocess.run(self.base + list(verb), cwd=self.folder, env=clean_env(), stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=300)
        need(r.returncode == 0, f"racmem {' '.join(verb)} failed: {(r.stdout + r.stderr)[-400:]}")
        need(listeners(self.port) == [self.p.pid], "a CLI verb replaced the server")
        return r.stdout

    @property
    def token(self):
        return (self.root / "mcp-token").read_text().strip()

    def stop(self):
        code = stop_process(self.p, 120)
        self.stamp.wait(30)
        need(code == 0, f"server exit code {code}")
        need(not listeners(self.port), f"port {self.port} is still in use")

    def kill(self):
        if self.p.poll() is None:
            self.p.terminate()
            try:
                self.p.wait(60)
            except subprocess.TimeoutExpired:
                self.p.kill()
                self.p.wait()
        self.stamp.wait(30)


def body(tool, args, rid=1):
    return json.dumps({"jsonrpc": "2.0", "id": rid, "method": "tools/call", "params": {"name": tool, "arguments": args}}).encode()


def failed(raw):
    return b'"isError":true' in raw or b'"error":{"code"' in raw


def text_of(raw):
    lines = [x[5:] for x in raw.decode().splitlines() if x.startswith("data:")]
    r = json.loads(lines[-1] if lines else raw)
    return r["result"]["content"][0]["text"] if "result" in r else json.dumps(r)


class Client:
    """Blocking client that counts every call it makes."""

    def __init__(self, server):
        self.server, self.calls = server, {}
        self.headers = {"content-type": "application/json", "accept": "application/json, text/event-stream", "authorization": f"Bearer {server.token}"}

    def call(self, tool, **args):
        req = urllib.request.Request(f"http://127.0.0.1:{self.server.port}/mcp", body(tool, args), self.headers)
        with urllib.request.urlopen(req, timeout=300) as r:
            raw = r.read()
        key = (tool, "error" if failed(raw) else "success")
        self.calls[key] = self.calls.get(key, 0) + 1
        return key[1] == "success", text_of(raw)

    def must(self, tool, **args):
        ok, text = self.call(tool, **args)
        need(ok, f"{tool} failed: {text[:400]}")
        return json.loads(text)["data"]
