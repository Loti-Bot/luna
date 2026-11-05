"""Compares two quick-mode summaries and fails on a regression.

python compare.py out/quick/base.json out/quick/head.json [--thresholds thresholds.toml]

Prints a Markdown table (readable in a terminal, rendered in a GitHub job summary) and exits 1
when any gated metric got worse than its threshold in thresholds.toml, 2 on unusable input.
Each side is the median of its repetitions, so a single slow run cannot fail the check.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

HERE = Path(__file__).parent


@dataclass(frozen=True)
class Threshold:
    better: Literal["higher", "lower"]
    max_regression_pct: float
    # Changes smaller than this, in the metric's unit, never fail: a 0.3 us move on a 2 us
    # latency is 15% but below what a CI runner can resolve.
    min_delta: float = 0.0
    unit: str = ""


@dataclass(frozen=True)
class Summary:
    label: str
    workload: dict[str, object]
    median: dict[str, float]
    runs: list[dict[str, float]]
    failed_runs: int


@dataclass(frozen=True)
class Row:
    metric: str
    base: float
    head: float
    change_pct: float
    noise_pct: float
    limit: Threshold | None
    status: str


class BadInputError(Exception):
    pass


def load_thresholds(path: Path) -> dict[str, Threshold]:
    raw = tomllib.loads(path.read_text(encoding="utf-8"))
    metrics = raw.get("metrics")
    if not isinstance(metrics, dict):
        raise BadInputError(f"{path}: no [metrics.<name>] tables")
    out: dict[str, Threshold] = {}
    for name, spec in metrics.items():  # pyright: ignore[reportUnknownVariableType]
        if not isinstance(spec, dict) or spec.get("better") not in {"higher", "lower"}:
            raise BadInputError(f'{path}: [metrics.{name}] needs better = "higher" or "lower"')
        try:
            out[str(name)] = Threshold(  # pyright: ignore[reportUnknownArgumentType]
                better=spec["better"],  # pyright: ignore[reportUnknownArgumentType]
                max_regression_pct=float(spec["max_regression_pct"]),  # pyright: ignore[reportUnknownArgumentType]
                min_delta=float(spec.get("min_delta", 0.0)),  # pyright: ignore[reportUnknownArgumentType, reportUnknownMemberType]
                unit=str(spec.get("unit", "")),  # pyright: ignore[reportUnknownArgumentType, reportUnknownMemberType]
            )
        except (KeyError, TypeError, ValueError) as e:
            raise BadInputError(f"{path}: [metrics.{name}]: {e}") from e
    return out


def load_summary(path: Path) -> Summary:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as e:
        raise BadInputError(f"{path}: {e}") from e
    if not isinstance(raw, dict) or raw.get("schema") != 1:  # pyright: ignore[reportUnknownMemberType]
        raise BadInputError(f"{path}: not a schema 1 quick summary (python run.py --quick)")
    return Summary(
        label=str(raw["label"]),  # pyright: ignore[reportUnknownArgumentType]
        workload=raw["workload"],  # pyright: ignore[reportUnknownArgumentType]
        median={str(k): float(v) for k, v in raw["median"].items()},  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType, reportUnknownArgumentType]
        runs=[{str(k): float(v) for k, v in run.items()} for run in raw["runs"]],  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType, reportUnknownArgumentType]
        failed_runs=int(raw.get("failed_runs", 0)),  # pyright: ignore[reportUnknownArgumentType, reportUnknownMemberType]
    )


def spread_pct(runs: list[dict[str, float]], metric: str) -> float:
    """Half the min-to-max range as a share of the median: how far one rep strays from the middle."""
    values = [r[metric] for r in runs if metric in r]
    if len(values) < 2:  # noqa: PLR2004
        return 0.0
    mid = statistics.median(values)
    return 0.0 if mid == 0 else (max(values) - min(values)) / 2 / abs(mid) * 100


def compare(base: Summary, head: Summary, thresholds: dict[str, Threshold]) -> list[Row]:
    keys = ("scenario", "events", "guilds", "members")
    if any(base.workload.get(k) != head.workload.get(k) for k in keys):
        raise BadInputError(f"the summaries ran different workloads: {base.workload} vs {head.workload}")
    missing = [m for m in thresholds if m not in base.median or m not in head.median]
    if missing:
        raise BadInputError(f"gated metrics missing from a summary: {', '.join(missing)}")
    rows: list[Row] = []
    for metric in [*thresholds, *(m for m in head.median if m not in thresholds and m in base.median)]:
        b, h = base.median[metric], head.median[metric]
        change = 0.0 if b == 0 else (h - b) / abs(b) * 100
        noise = max(spread_pct(base.runs, metric), spread_pct(head.runs, metric))
        limit = thresholds.get(metric)
        status = "info"
        if limit is not None:
            worse = change if limit.better == "lower" else -change
            if worse > limit.max_regression_pct and abs(h - b) > limit.min_delta:
                status = "REGRESSED"
            elif -worse > limit.max_regression_pct and abs(h - b) > limit.min_delta:
                status = "improved"
            else:
                status = "ok"
        rows.append(Row(metric, b, h, change, noise, limit, status))
    return rows


def fmt(v: float) -> str:
    return f"{v:,.0f}" if abs(v) >= 1000 else f"{v:.3g}" if abs(v) < 10 else f"{v:.1f}"  # noqa: PLR2004


def table(rows: list[Row], base: Summary, head: Summary) -> str:
    lines = [
        f"| metric | {base.label} | {head.label} | change | limit | noise | |",
        "| --- | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for r in rows:
        unit = f" {r.limit.unit}" if r.limit and r.limit.unit else ""
        if r.limit is None:
            limit = ""
        else:
            arrow = "-" if r.limit.better == "higher" else "+"
            limit = f"{arrow}{r.limit.max_regression_pct:g}%"
        status = f"**{r.status}**" if r.status == "REGRESSED" else r.status
        lines.append(
            f"| {r.metric} | {fmt(r.base)}{unit} | {fmt(r.head)}{unit} | {r.change_pct:+.1f}% | {limit} "
            f"| +/-{r.noise_pct:.1f}% | {status} |"
        )
    return "\n".join(lines)


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("base", type=Path)
    p.add_argument("head", type=Path)
    p.add_argument("--thresholds", type=Path, default=HERE / "thresholds.toml")
    a = p.parse_args()
    try:
        thresholds = load_thresholds(a.thresholds)
        base, head = load_summary(a.base), load_summary(a.head)
        rows = compare(base, head, thresholds)
    except BadInputError as e:
        print(f"compare.py: {e}", file=sys.stderr)
        return 2
    regressed = [r.metric for r in rows if r.status == "REGRESSED"]
    reps = f"{len(base.runs)} and {len(head.runs)} reps"
    print(f"### Quick benchmark: {head.label} vs {base.label}\n")
    print(f"Medians of {reps}. Noise is the larger side's half range across reps.\n")
    for side in (base, head):
        if side.failed_runs:
            print(f"{side.label}: {side.failed_runs} run(s) stalled and were retried; see the job log.\n")
    print(table(rows, base, head))
    print()
    if regressed:
        print(f"Regressed past threshold: {', '.join(regressed)}.")
        return 1
    print("No metric regressed past its threshold.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
