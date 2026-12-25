"""Open-loop MCP load generator. Own process, asyncio, keep-alive connections. argv: job.json.
Writes one JSON line per call: op, tool, sched, sent, end, result, code, first."""
import asyncio
import ctypes
import gc
import json
import re
import signal
import sys
import time

import arms


class Http:
    def __init__(self, port, token):
        self.port, self.free = port, []
        self.head = (f"POST /mcp HTTP/1.1\r\nhost: 127.0.0.1:{port}\r\ncontent-type: application/json\r\naccept: application/json, text/event-stream\r\n"
                     f"authorization: Bearer {token}\r\ncontent-length: ").encode()

    async def post(self, body):
        reader, writer = self.free.pop() if self.free else await asyncio.open_connection("127.0.0.1", self.port, limit=2**24)
        writer.write(self.head + str(len(body)).encode() + b"\r\n\r\n" + body)
        head = (await reader.readuntil(b"\r\n\r\n")).lower()
        if b"transfer-encoding: chunked" in head:
            parts = []
            while size := int((await reader.readline()).split(b";")[0], 16):
                parts.append(await reader.readexactly(size))
                await reader.readexactly(2)
            await reader.readexactly(2)
            data = b"".join(parts)
        else:
            data = await reader.readexactly(int(re.search(rb"content-length: (\d+)", head)[1]))
        self.free.append((reader, writer))
        return int(head.split(b" ", 2)[1]), data


def request(o, ids, corpus):
    """(tool, arguments) of a scheduled operation."""
    pid, op = ids[o["project"]], o["op"]
    if op == "query":
        return "query", {"projectId": pid, "query": o["text"], "sessionId": "bench", "scope": o["scope"]}
    if op == "add":
        return "add_memory", {"projectId": pid, "content": o["text"]}
    if op == "update":
        return "update_memory", {"projectId": pid, "hash": o["hash"], "ttlDays": o["ttl"]}
    if op == "delete":
        return "delete_memory", {"projectId": pid, "hash": o["hash"]}
    if op == "statistics":
        return "get_statistics", {"projectId": pid, "section": "engine"}
    if op == "watch_status":
        return "get_watch_status", {"projectId": pid}
    if op == "ingest":
        return "ingest", {"projectId": pid, "path": f"{corpus}/p{o['project']}/d1"}
    return "initialize_workspace", {"projectId": pid, "name": f"bench-{o['id']}"}


async def main(job):
    http, out, stop, tasks = Http(job["port"], job["token"]), [], asyncio.Event(), set()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    shift = time.time() - time.perf_counter()
    ready = []
    with open(job["ops"]) as f:
        for o in map(json.loads, f):
            if o["op"] not in ("edit", "create", "remove", "rename"):
                tool, args = request(o, job["ids"], job["corpus"])
                ready.append((job["start"] + o["t"], o, tool, arms.body(tool, args)))

    async def call(op, tool, body, sched, first):
        sent, code, data = time.perf_counter() + shift, None, b""
        try:
            status, data = await http.post(body)
            result = "error" if status != 200 or arms.failed(data) else "success"
            if result == "error":
                code = "bank-busy" if b"bank-busy" in data else data[-300:].decode(errors="replace")
        except (OSError, asyncio.IncompleteReadError) as e:
            result, code = "transport", repr(e)
        out.append({"op": op, "tool": tool, "sched": sched, "sent": sent, "end": time.perf_counter() + shift, "result": result, "code": code, "first": first})
        return data if result == "success" else None

    async def perform(sched, o, tool, body):
        data = await call(o["op"], tool, body, sched, True)
        if o["op"] == "workspace" and data:
            pid, ws = job["ids"][o["project"]], json.loads(arms.text_of(data))["data"]["workspaceId"]
            for t, a in (("add_memory", {"projectId": pid, "workspaceId": ws, "content": f"Draft {o['id']} in a workspace."}),
                         ("close_workspace", {"projectId": pid, "workspaceId": ws, "keep": []})):
                await call(o["op"], t, arms.body(t, a), time.perf_counter() + shift, False)

    for sched, o, tool, body in ready:
        # macOS delays a timer in proportion to its length, so the last 20 ms are slept in 1 ms steps.
        while (wait := sched - (time.perf_counter() + shift)) > 0 and not stop.is_set():
            if wait > .02:
                try:
                    await asyncio.wait_for(stop.wait(), wait - .02)
                except TimeoutError:
                    pass
            else:
                await asyncio.sleep(min(wait, .001))
        if stop.is_set():
            break
        t = asyncio.create_task(perform(sched, o, tool, body))
        tasks.add(t)
        t.add_done_callback(tasks.discard)
    # Never cancel: the server counts every request it received.
    results = await asyncio.gather(*tasks, return_exceptions=True)
    with open(job["out"], "w") as f:
        f.writelines(json.dumps(r) + "\n" for r in out)
    broken = [r for r in results if isinstance(r, BaseException)]
    if broken:
        raise broken[0]


def prefer_this_thread():
    """macOS user-interactive QoS for the generator only, so background workers do not delay its timers."""
    if ctypes.CDLL(None).pthread_set_qos_class_self_np(0x21, 0) != 0:
        raise OSError("the QoS class was refused")


if __name__ == "__main__":
    gc.disable()
    prefer_this_thread()
    with open(sys.argv[1]) as job_file:
        asyncio.run(main(json.load(job_file)))
