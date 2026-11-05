# Benchmarks

Luna, discord.py and shoal connect to a fake Discord on 127.0.0.1 and replay pre-built gateway
traffic. Nothing here talks to the real Discord: `clients/common.py` refuses to resolve any other
host.

| File | What it does |
| --- | --- |
| `gen.py` | Builds the gateway frames for each scenario into `out/frames/<scenario>/`. Deterministic: fixed seeds, no clock. |
| `fakecord.ts` | The fake Discord (REST and gateway) for Bun. Replays the frames as fast as the client reads them. |
| `clients/` | One bot per library doing the same work, plus `common.py` (timing, memory, the `RESULT` line). |
| `run.py` | Starts `fakecord.ts`, runs the clients, collects their results. Full mode and quick mode, below. |
| `compare.py` | Compares two quick-mode summaries; exits 1 on a regression past `thresholds.toml`. |
| `thresholds.toml` | Per-metric regression limits for `compare.py`. |
| `ruff.toml` | Lint settings for these scripts: the root config minus rules that do not fit a CLI harness. |
| `profile_client.py` | Runs one client under cProfile and prints the hottest functions. |
| `report.html` | The published comparison. Its numbers are copied in by hand from a full run. |

`out/` and `.venv-*/` are gitignored.

## Requirements

- [uv](https://docs.astral.sh/uv/) and a Rust toolchain (to build Luna's native extension).
- [Bun](https://bun.sh) 1.1 or newer on `PATH`. `fakecord.ts` only imports `node:fs`, `node:path`
  and Bun's built-in `Bun.serve`, so there is nothing to `bun install`:
  - Linux and macOS: `curl -fsSL https://bun.sh/install | bash`
  - Windows: `powershell -c "irm bun.sh/install.ps1 | iex"`
  - In CI: `oven-sh/setup-bun`.
- `psutil` in the interpreter that runs a client (memory and CPU readings). It is not a Luna
  dependency, so it is added per run below rather than to `pyproject.toml`.

Always benchmark a release build. A debug `_native` extension makes Luna several times slower and
the numbers meaningless. `uv sync` builds with the release profile set in `pyproject.toml`.

## Quick mode: catching regressions

One Luna build (or several, interleaved), one small fixed workload, about a minute.

```sh
uv sync
uv run --with psutil python bench/run.py --quick
```

The workload is the `quick` scenario in `gen.py`: one shard, 50 guilds of 100 members, then
60,000 events after `!mark` (45,000 messages with an `on_message` listener, 1,200 of them `!ping`
commands, and 15,000 typing, presence and reaction events nobody handles). `run.py` builds the
frames the first time and again whenever `gen.py` changes.

Each repetition is a fresh process. One warm-up round is thrown away, then `--reps` rounds (default
5) are kept. A run that fails (a client that stalls hits a 120 s timeout) is retried once and
counted in `failed_runs`; a second failure in a row stops the run. The summary,
`bench/out/quick/<label>.json`, holds every run and the median of each metric:

| Metric | Meaning |
| --- | --- |
| `events_per_s` | Stream events divided by the time from `!mark` to `!done`. |
| `dispatch_p50_us`, `dispatch_p99_us` | Per event, from a decoded frame reaching Python until its listeners and commands are scheduled (`Bot._on_dispatch`). Stream events only. |
| `peak_rss_mb` | Peak resident memory of the client process. |
| `cpu_s` | User plus system CPU of the client process, Rust threads included. |
| `startup_s` | Process start to the first `!mark` command running. Reported, not gated. |

### Comparing two builds

Pass each build's interpreter with a label. Runs alternate between them, so a machine that heats up
or gets busier part way through affects both alike:

```sh
git worktree add ../luna-base main
(cd ../luna-base && uv sync && uv pip install psutil)
uv pip install psutil
uv run --no-sync python bench/run.py --quick --reps 7 \
    --python base=../luna-base/.venv/bin/python \
    --python head=.venv/bin/python
uv run python bench/compare.py bench/out/quick/base.json bench/out/quick/head.json
```

On Windows the interpreters are `.venv\Scripts\python.exe`. The harness (`bench/`) always comes
from the checkout you run it in; the other build only supplies the library.

`compare.py` prints a Markdown table and exits 1 if any metric in `thresholds.toml` got worse by
more than `max_regression_pct` and by more than `min_delta` (in the metric's unit), 2 if the
summaries are unusable or ran different workloads. Metrics without a threshold are shown as `info`.
The `noise` column is half the min-to-max range across one side's repetitions, as a share of its
median; when it is close to a limit, rerun with more `--reps` before trusting the verdict.

### In CI

`.github/workflows/bench.yml` runs on every pull request: it builds the base commit and the head
in one job, runs quick mode on both interleaved with `--reps 7`, and writes the `compare.py` table
to the job summary. The job fails on a regression. It needs only a read token and posts no
comments. Add the `bench:skip` label to a pull request to skip it (for docs-only changes, or when a
regression is intended and explained in the description); removing the label runs it again.

### Setting thresholds

A limit must sit above the noise of comparing a commit with itself, or the check fails at random.
To measure that noise, run quick mode twice on one commit and compare the runs:

```sh
uv run --with psutil python bench/run.py --quick --reps 7 --python a=.venv/bin/python --python b=.venv/bin/python
uv run python bench/compare.py bench/out/quick/a.json bench/out/quick/b.json
```

Do it a few times, also comparing summaries from separate invocations, and set each limit above the
largest change seen. The current values and the measurements behind them are in
`thresholds.toml`. In short: dispatch p50, peak RSS and CPU time move by about 1% between
interleaved runs of one commit, while wall-clock events/s can move by 15% or more on a busy machine,
so events/s only has a loose backstop limit.

## Full mode: the published comparison

All three libraries, every scenario in `run.py`, a few minutes per scenario. The libraries each get
their own virtual environment inside `bench/`:

```sh
cd bench
uv venv .venv-luna --python 3.13
uv pip install --python .venv-luna/Scripts/python.exe .. psutil
uv venv .venv-dpy --python 3.13
uv pip install --python .venv-dpy/Scripts/python.exe discord.py orjson psutil
uv venv .venv-shoal --python 3.13
uv pip install --python .venv-shoal/Scripts/python.exe --prerelease=allow shoal psutil

python gen.py              # all scenarios, about 1 GB of frames
python run.py              # or: python run.py messages commands --reps 5
```

(Use `bin/python` instead of `Scripts/python.exe` outside Windows.) Results accumulate in
`out/results.json`, one entry per scenario with every run of every library. `report.html` is
updated by hand from the medians of those runs.

To see where time goes in one client:

```sh
python gen.py messages
bun fakecord.ts messages &
.venv-luna/Scripts/python.exe profile_client.py clients/luna_client.py --stream --listen
```
