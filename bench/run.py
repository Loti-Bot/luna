"""Runs the benchmarks against a fake Discord (fakecord.ts).

Full comparison of Luna, discord.py and shoal; writes out/results.json:
    python run.py [scenario ...] [--reps N] [--libs luna,discord.py,shoal]

Quick regression check, Luna only, one small fixed workload; writes out/quick/<label>.json:
    python run.py --quick [--reps N] [--python LABEL=INTERPRETER ...]

See README.md for both workflows.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import platform
import statistics
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

HERE = Path(__file__).parent
OUT = HERE / "out"
_BIN = ("Scripts", "python.exe") if sys.platform == "win32" else ("bin", "python")
PY = {
    "luna": str(HERE / ".venv-luna" / Path(*_BIN)),
    "discord.py": str(HERE / ".venv-dpy" / Path(*_BIN)),
    "shoal": str(HERE / ".venv-shoal" / Path(*_BIN)),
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

QUICK_SCENARIO = "quick"
QUICK_FLAGS = ["--stream", "--listen", "--latency"]
QUICK_REPS = 5
QUICK_SCHEMA = 1


def import_times(reps: int = 15) -> dict[str, dict[str, float]]:
    timings: dict[str, dict[str, float]] = {}
    for lib, statement in IMPORT.items():
        _ = subprocess.run([PY[lib], "-c", statement], check=True)  # warm the bytecode cache
        base: list[float] = []
        full: list[float] = []
        for _ in range(reps):
            started = time.perf_counter()
            _ = subprocess.run([PY[lib], "-c", "pass"], check=True)
            base.append(time.perf_counter() - started)
            started = time.perf_counter()
            _ = subprocess.run([PY[lib], "-c", statement], check=True)
            full.append(time.perf_counter() - started)

        timings[lib] = {"process_s": statistics.median(full), "interpreter_s": statistics.median(base)}
        full_ms = timings[lib]["process_s"] * 1000
        bare_ms = timings[lib]["interpreter_s"] * 1000
        print(f"  import {lib:11} {full_ms:7.1f} ms (bare interpreter {bare_ms:.1f} ms)", flush=True)
    return timings


def run_client(python: str, lib: str, flags: list[str], timeout: float) -> dict[str, object]:
    command = [python, "-I", str(HERE / "clients" / CLIENT[lib]), *flags, "--timeout", str(timeout)]
    started = time.perf_counter()
    process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8")
    assert process.stdout is not None
    result: dict[str, object] = {"error": "no result"}
    tail: list[str] = []
    for line in process.stdout:
        if line.startswith("RESULT "):
            result = json.loads(line[7:])
            result["wall_s"] = round(time.perf_counter() - started, 4)
        else:
            tail = [*tail[-5:], line.rstrip()[:300]]
    _ = process.wait()
    if "error" in result:
        result["log"] = tail
    return result


@contextlib.contextmanager
def fakecord(frames: str) -> Iterator[None]:
    server = subprocess.Popen(["bun", str(HERE / "fakecord.ts"), frames], stdout=subprocess.PIPE, text=True)
    assert server.stdout is not None
    try:
        _ = server.stdout.readline()  # "fakecord ... on <port>" once it is listening
        yield
    finally:
        server.kill()
        _ = server.wait()


def machine(python: str) -> dict[str, str]:
    return {
        "cpu": platform.processor() or platform.machine(),
        "os": platform.platform(),
        "python": subprocess.check_output(
            [python, "-c", "import platform;print(platform.python_version())"], text=True
        ).strip(),
    }


def full(args: argparse.Namespace) -> None:
    libs: list[str] = args.libs.split(",")
    path = OUT / "results.json"
    results: dict[str, object] = json.loads(path.read_text()) if path.exists() else {}
    results["machine"] = {
        **machine(PY["luna"]),
        "versions": {
            lib: subprocess.check_output(
                [PY[lib], "-c", f"import importlib.metadata as m;print(m.version({dist!r}))"], text=True
            ).strip()
            for lib, dist in (("luna", "luna"), ("discord.py", "discord.py"), ("shoal", "shoal"))
        },
    }

    names: list[str] = args.scenarios or ["import", *SCENARIOS]
    for name in names:
        print(f"== {name}", flush=True)
        if name == "import":
            results["import"] = import_times()
            _ = path.write_text(json.dumps(results, indent=1))
            continue

        frames, flags, reps = SCENARIOS[name]
        reps = args.reps or reps
        meta = json.loads((OUT / "frames" / frames / "meta.json").read_text())
        flags = [*flags, "--channel", str(meta["channel_id"])]

        runs: dict[str, list[dict[str, object]]] = {lib: [] for lib in libs}
        with fakecord(frames):
            for rep in range(reps):
                for lib in libs:
                    client_result = run_client(PY[lib], lib, flags, timeout=600)
                    runs[lib].append(client_result)
                    brief = {
                        key: client_result.get(key)
                        for key in ("mark_s", "done_s", "wall_s", "peak_mb", "cpu_s", "error")
                    }
                    print(
                        f"  {rep} {lib:11} {brief} {client_result.get('cache')} {client_result.get('rest', '')}",
                        flush=True,
                    )

        results[name] = {"meta": meta, "runs": runs}
        _ = path.write_text(json.dumps(results, indent=1))


def quick_frames() -> dict[str, object]:
    """Builds the quick scenario's frames unless they already match the current gen.py."""
    frames_dir = OUT / "frames" / QUICK_SCENARIO
    gen = HERE / "gen.py"
    digest = hashlib.sha256(gen.read_bytes()).hexdigest()
    stamp = frames_dir / "gen.sha256"
    if not (stamp.exists() and stamp.read_text() == digest and (frames_dir / "meta.json").exists()):
        print(f"== building {QUICK_SCENARIO} frames", flush=True)
        _ = subprocess.run([sys.executable, str(gen), QUICK_SCENARIO], check=True)
        _ = stamp.write_text(digest)
    meta: dict[str, object] = json.loads((frames_dir / "meta.json").read_text())
    return meta


def num(fields: dict[str, object], key: str) -> float:
    value = fields.get(key)
    if not isinstance(value, int | float):
        msg = f"client result has no number {key!r}: {fields}"
        raise TypeError(msg)
    return float(value)


def quick_metrics(client_result: dict[str, object], events: int) -> dict[str, float]:
    """The numbers compare.py gates on, from one client result line."""
    mark = num(client_result, "mark_s")
    dispatch = client_result.get("dispatch")
    if not isinstance(dispatch, dict):
        msg = "client result has no dispatch timings; was --latency passed?"
        raise TypeError(msg)
    timings: dict[str, object] = dispatch  # pyright: ignore[reportUnknownVariableType]
    return {
        "events_per_s": round(events / (num(client_result, "done_s") - mark)),
        "dispatch_p50_us": num(timings, "p50_us"),
        "dispatch_p99_us": num(timings, "p99_us"),
        "peak_rss_mb": num(client_result, "peak_mb"),
        "cpu_s": num(client_result, "cpu_s"),
        "startup_s": mark,
    }


def run_quick_client(label: str, python: str, flags: list[str], failures: dict[str, int]) -> dict[str, object] | None:
    """Retries once, since one stalled run is the machine but two in a row are the build. None after the second."""
    client_result = run_client(python, "luna", flags, timeout=120)
    if "error" not in client_result:
        return client_result

    print(f"  {label} failed, retrying: {client_result['error']}\n    {client_result.get('log')}", file=sys.stderr)
    failures[label] += 1
    client_result = run_client(python, "luna", flags, timeout=120)
    if "error" not in client_result:
        return client_result

    print(f"{label} failed twice: {client_result['error']}\n  {client_result.get('log')}", file=sys.stderr)
    return None


def quick(args: argparse.Namespace) -> int:
    targets: list[tuple[str, str]] = []
    for spec in args.python or [f"luna={sys.executable}"]:
        label, separator, python = str(spec).partition("=")
        if not separator or not label or not python:
            print(f"--python takes LABEL=INTERPRETER, got {spec!r}", file=sys.stderr)
            return 2
        # absolute(), not resolve(): following a venv's python symlink would leave the venv.
        targets.append((label, str(Path(python).absolute())))

    reps: int = args.reps or QUICK_REPS
    meta = quick_frames()
    events = num(meta, "events")
    flags = [*QUICK_FLAGS, "--channel", str(meta["channel_id"])]
    runs: dict[str, list[dict[str, float]]] = {label: [] for label, _ in targets}
    failures = dict.fromkeys(runs, 0)

    started = time.perf_counter()
    with fakecord(QUICK_SCENARIO):
        for rep in range(-1, reps):
            # Alternate the order each round so neither build always runs on the warmer machine.
            order = targets if rep % 2 == 0 else targets[::-1]
            for label, python in order:
                client_result = run_quick_client(label, python, flags, failures)
                if client_result is None:
                    return 1
                metrics = quick_metrics(client_result, events)
                # Round -1 is a warm-up: first runs pay for bytecode compilation and cold file caches.
                print(f"  {'warm' if rep < 0 else rep:>4} {label:8} {metrics}", flush=True)
                if rep >= 0:
                    runs[label].append(metrics)
    print(f"== {reps} reps x {len(targets)} in {time.perf_counter() - started:.0f}s", flush=True)

    out_dir: Path = args.out_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    for label, python in targets:
        keys = runs[label][0].keys()
        summary = {
            "schema": QUICK_SCHEMA,
            "label": label,
            "machine": machine(python),
            "workload": {"scenario": QUICK_SCENARIO, "flags": QUICK_FLAGS, **meta},
            "reps": reps,
            "failed_runs": failures[label],
            "median": {metric: statistics.median(run[metric] for run in runs[label]) for metric in keys},
            "runs": runs[label],
        }
        path = out_dir / f"{label}.json"
        _ = path.write_text(json.dumps(summary, indent=1))
        print(f"  wrote {path}", flush=True)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("scenarios", nargs="*")
    parser.add_argument("--reps", type=int)
    parser.add_argument("--libs", default="luna,discord.py,shoal")
    parser.add_argument("--quick", action="store_true", help="Luna-only regression run on a small fixed workload")
    parser.add_argument(
        "--python",
        action="append",
        metavar="LABEL=INTERPRETER",
        help="quick mode: an interpreter with luna and psutil installed; repeat to interleave builds "
        "(default: luna=<this interpreter>)",
    )
    parser.add_argument("--out-dir", type=Path, default=OUT / "quick", help="quick mode: where <label>.json goes")
    args = parser.parse_args()
    if args.quick:
        return quick(args)
    full(args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
