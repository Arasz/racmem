"""Packs any commit as a new arm. Reads the repository with `git archive` only; builds and installs under bench/."""
import json
import pathlib
import re
import shutil
import subprocess

import arms
from arms import BENCH, need

SAMPLE = BENCH / "build/pr"      # holds the untracked model weights and MLX runtime
UNTRACKED = ("src/AiRaccoon/mlx-runtime", "src/AiRaccoon/Models/granite-embedding-small-english-r2/model_fp16.onnx_data")
MANIFEST = "src/AiRaccoon/Models/granite-embedding-small-english-r2/ai-raccoon.manifest.json"


def sh(*cmd, cwd=None):
    r = subprocess.run([str(c) for c in cmd], cwd=cwd, env=arms.clean_env(), stdin=subprocess.DEVNULL, capture_output=True, text=True)
    need(r.returncode == 0, f"{cmd[0]} {cmd[1]} failed: {(r.stdout + r.stderr)[-1500:]}")
    return r.stdout.strip()


def pack(repo, commit, arm, role, name=None):
    known = json.loads(arms.CONFIG.read_text())
    need(str(arm) not in known, f"arm {arm} exists; use a free number")
    sha = sh("git", "-C", repo, "rev-parse", "--verify", f"{commit}^{{commit}}")
    build, target = BENCH / f"build/a{arm}", BENCH / f"arms/a{arm}"
    need(not target.exists(), f"{target} exists; remove it first")
    shutil.rmtree(build, ignore_errors=True)
    build.mkdir(parents=True)
    tar = build.parent / f"a{arm}.tar"
    sh("git", "-C", repo, "archive", "-o", tar, sha)
    sh("tar", "-xf", tar, "-C", build)
    tar.unlink()
    need((build / MANIFEST).read_bytes() == (SAMPLE / MANIFEST).read_bytes(), "this commit uses another embedding model: supply its weights by hand")
    for u in UNTRACKED:
        sh("cp", "-cRp", SAMPLE / u, (build / u).parent if (SAMPLE / u).is_dir() else build / u)
    major, minor = (build / "VERSION").read_text().strip().split(".")[:2]
    used = {int(m[1]) for f in (BENCH / "feed").iterdir() if (m := re.search(rf"\.{major}\.{minor}\.(\d+)\.nupkg$", f.name))}
    version = f"{major}.{minor}.{max(used | {9000}) + 1}"       # unique, because NuGet caches by version
    (build / "VERSION").write_text(version + "\n")
    sh("dotnet", "pack", "src/AiRaccoon/AiRaccoon.csproj", "-c", "Release", "-p:RuntimeIdentifiers=osx-arm64", f"-p:SourceRevisionId={sha}", "-o", BENCH / "feed", cwd=build)
    sh("dotnet", "tool", "install", "racmem", "--version", version, "--tool-path", target, "--configfile", BENCH / "nuget-local.config", cwd=BENCH)
    known[str(arm)] = {"name": name or f"{commit} ({sha[:8]})", "role": role, "folder": f"a{arm}", "version": f"{version}+{sha[:8]}", "hash": arms.install_hash(f"a{arm}")}
    arms.write_json(arms.CONFIG, known)
    return known[str(arm)]
