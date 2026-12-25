"""Seeded file tree and its expected final state."""
import json
import pathlib
import random

from schedule import WORDS

# Extensions the server stores (CodeExtensions.cs and the md/json/txt handlers, same in base and PR). yaml is not one.
STORED = {"md", "json", "txt", "cs", "ts", "py"}
MIX = [("md", 35), ("cs", 15), ("ts", 15), ("py", 15), ("json", 5), ("txt", 5), ("yaml", 5), ("bin", 5)]
FILES_PER_MB, EMPTY_MB = 33, 50     # first guess (about 20,000 files for 600 MB) and the preallocated vector tables


def content(ext, token):
    r = random.Random(token)

    def text(n):
        return " ".join(r.choice(WORDS) for _ in range(n))
    if ext == "bin":
        return b"\x00\xff" + r.randbytes(2000) + token.encode()
    if ext == "md":
        return (f"# Document\n\nmarker {token} here\n\n" + "\n\n".join(f"## Section {i}\n\n{text(90)}" for i in range(9))).encode()
    if ext == "json":
        return json.dumps({"marker": f"word {token} word", "text": [text(30) for _ in range(12)]}, indent=1).encode()
    if ext == "cs":
        return (f"// marker {token} here\nnamespace N;\n" + "\n".join(f"public class C{r.randrange(10**6)}\n{{\n    /* {text(20)} */\n    public int F{i}(int a) => a * {i};\n}}" for i in range(24))).encode()
    if ext == "ts":
        return (f"// marker {token} here\n" + "\n".join(f"/* {text(20)} */\nexport function f{i}(a: number) {{\n  return a * {i};\n}}" for i in range(24))).encode()
    if ext == "py":
        return (f"# marker {token} here\n" + "\n".join(f"# {text(20)}\ndef f{i}(a):\n    return a * {i}\n" for i in range(24))).encode()
    return (f"marker {token} here\n" + "\n".join(text(60) for _ in range(10))).encode()


def missing_files(target_mb, now_mb, empty_mb, files):
    """Files to add at the measured size per file. Within 5% of the target is enough."""
    if now_mb >= .95 * target_mb:
        return 0
    return round((target_mb - now_mb) / ((now_mb - empty_mb) / files))


def add_files(folder, p, manifest, count):
    dirs = [(a, f"p{a}/d{b}") for a in range(p.projects) for b in range(p.folders)]
    for i in range(len(manifest), len(manifest) + count):
        project, d = dirs[i % len(dirs)]
        ext = random.Random(f"{p.seed}:file:{i}").choices([m[0] for m in MIX], [m[1] for m in MIX])[0]
        token, path = f"tk{p.seed}f{i:06d}zq", f"{d}/f{i}.{ext}"
        (pathlib.Path(folder) / path).write_bytes(content(ext, token))
        manifest.append({"path": path, "project": project, "token": token, "stored": ext in STORED})


def generate(folder, p):
    """Writes the tree, returns the manifest. Probe files are extra and are not in it."""
    folder, out = pathlib.Path(folder), []
    for a in range(p.projects):
        for b in range(p.folders):
            (folder / f"p{a}/d{b}").mkdir(parents=True)
        (folder / f"p{a}/d0/probe.md").write_bytes(content("md", f"probe{a}start"))
    add_files(folder, p, out, max(p.projects * p.folders, p.bank_mb * FILES_PER_MB))
    return out


def final_state(manifest, ops):
    """path -> last token, or None when the file must not be stored."""
    s = {m["path"]: m["token"] for m in manifest}
    for o in ops:
        if o["op"] in ("edit", "create"):
            s[o["path"]] = o["token"]
        elif o["op"] == "remove":
            del s[o["path"]]
        elif o["op"] == "rename":
            s[o["to"]] = s.pop(o["path"])
    return {k: (v if k.rsplit(".", 1)[1] in STORED else None) for k, v in s.items()}
