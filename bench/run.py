"""Runs every scenario against Luna, discord.py and shoal; writes out/results.json.

python run.py [scenario ...] [--reps N]
"""

from __future__ import annotations

import argparse
import json
import platform
import statistics
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).parent
OUT = HERE / "out"
PY = {
    "luna": str(HERE / ".venv-luna" / "Scripts" / "python.exe"),
    "discord.py": str(HERE / ".venv-dpy" / "Scripts" / "python.exe"),
    "shoal": str(HERE / ".venv-shoal" / "Scripts" / "python.exe"),
}
CLIENT = {"luna": "luna_client.py", "discord.py": "dpy_client.py", "shoal": "shoal_client.py"}
IMPORT = {
    "luna": "import luna, luna.commands, luna.events",
    "discord.py": "import discord; from discord.ext import commands",
    "shoal": "import shoal; from shoal import commands",
}

# scenario -> (frames to replay, client flags, repetitions)
SCENARIOS: dict[str, tuple[str, list[str], int]] = {
    "startup-small": ("startup-small", [], 5),
    "startup-large": ("startup-large", [], 3),
    "shards-16": ("shards-16", ["--shards", "16"], 3),
    "messages": ("messages", ["--stream", "--listen"], 3),
    "noise": ("noise", ["--stream"], 3),
    "commands": ("commands", ["--stream", "--pings", "100000"], 3),
    "mixed": ("mixed", ["--stream", "--pings", "2000"], 3),
    "rest": ("startup-small", ["--rest"], 3),
}


def import_times(reps: int = 15) -> dict[str, dict[str, float]]:
    out: dict[str, dict[str, float]] = {}
    for lib, stmt in IMPORT.items():
        _ = subprocess.run([PY[lib], "-c", stmt], check=True)  # warm the bytecode cache
        base: list[float] = []
        full: list[float] = []
        for _ in range(reps):
            t = time.perf_counter()
            _ = subprocess.run([PY[lib], "-c", "pass"], check=True)
            base.append(time.perf_counter() - t)
            t = time.perf_counter()
            _ = subprocess.run([PY[lib], "-c", stmt], check=True)
            full.append(time.perf_counter() - t)
        out[lib] = {"process_s": statistics.median(full), "interpreter_s": statistics.median(base)}
        full_ms = out[lib]["process_s"] * 1000
        bare_ms = out[lib]["interpreter_s"] * 1000
        print(f"  import {lib:11} {full_ms:7.1f} ms (bare interpreter {bare_ms:.1f} ms)", flush=True)
    return out


def one(lib: str, flags: list[str], timeout: float) -> dict[str, object]:
    cmd = [PY[lib], "-I", str(HERE / "clients" / CLIENT[lib]), *flags, "--timeout", str(timeout)]
    t = time.perf_counter()
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8")
    assert proc.stdout is not None
    result: dict[str, object] = {"error": "no result"}
    tail: list[str] = []
    for line in proc.stdout:
        if line.startswith("RESULT "):
            result = json.loads(line[7:])
            result["wall_s"] = round(time.perf_counter() - t, 4)
        else:
            tail = [*tail[-5:], line.rstrip()[:300]]
    _ = proc.wait()
    if "error" in result:
        result["log"] = tail
    return result


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("scenarios", nargs="*")
    p.add_argument("--reps", type=int)
    p.add_argument("--libs", default="luna,discord.py,shoal")
    a = p.parse_args()
    libs = a.libs.split(",")
    path = OUT / "results.json"
    results: dict[str, object] = json.loads(path.read_text()) if path.exists() else {}
    results["machine"] = {
        "cpu": platform.processor(),
        "os": platform.platform(),
        "python": subprocess.check_output(
            [PY["luna"], "-c", "import sys;print(sys.version.split()[0])"], text=True
        ).strip(),
        "versions": {
            lib: subprocess.check_output(
                [PY[lib], "-c", f"import importlib.metadata as m;print(m.version({dist!r}))"], text=True
            ).strip()
            for lib, dist in (("luna", "luna"), ("discord.py", "discord.py"), ("shoal", "shoal"))
        },
    }
    names = a.scenarios or ["import", *SCENARIOS]
    for name in names:
        print(f"== {name}", flush=True)
        if name == "import":
            results["import"] = import_times()
            path.write_text(json.dumps(results, indent=1))
            continue
        frames, flags, reps = SCENARIOS[name]
        reps = a.reps or reps
        meta = json.loads((OUT / "frames" / frames / "meta.json").read_text())
        flags = [*flags, "--channel", str(meta["channel_id"])]
        server = subprocess.Popen(["bun", str(HERE / "fakecord.ts"), frames], stdout=subprocess.PIPE, text=True)
        assert server.stdout is not None
        _ = server.stdout.readline()  # listening
        runs: dict[str, list[dict[str, object]]] = {lib: [] for lib in libs}
        try:
            for rep in range(reps):
                for lib in libs:
                    r = one(lib, flags, timeout=600)
                    runs[lib].append(r)
                    brief = {k: r.get(k) for k in ("mark_s", "done_s", "wall_s", "peak_mb", "cpu_s", "error")}
                    print(f"  {rep} {lib:11} {brief} {r.get('cache')} {r.get('rest', '')}", flush=True)
        finally:
            server.kill()
        results[name] = {"meta": meta, "runs": runs}
        path.write_text(json.dumps(results, indent=1))


if __name__ == "__main__":
    sys.exit(main())
