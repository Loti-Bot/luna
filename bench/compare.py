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
    # In the metric's unit. Smaller changes never fail: 0.3 us on a 2 us latency is 15%, but CI cannot resolve it.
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
    thresholds: dict[str, Threshold] = {}
    for name, spec in metrics.items():  # pyright: ignore[reportUnknownVariableType]
        if not isinstance(spec, dict) or spec.get("better") not in {"higher", "lower"}:
            raise BadInputError(f'{path}: [metrics.{name}] needs better = "higher" or "lower"')
        try:
            thresholds[str(name)] = Threshold(  # pyright: ignore[reportUnknownArgumentType]
                better=spec["better"],  # pyright: ignore[reportUnknownArgumentType]
                max_regression_pct=float(spec["max_regression_pct"]),  # pyright: ignore[reportUnknownArgumentType]
                min_delta=float(spec.get("min_delta", 0.0)),  # pyright: ignore[reportUnknownArgumentType, reportUnknownMemberType]
                unit=str(spec.get("unit", "")),  # pyright: ignore[reportUnknownArgumentType, reportUnknownMemberType]
            )
        except (KeyError, TypeError, ValueError) as error:
            raise BadInputError(f"{path}: [metrics.{name}]: {error}") from error
    return thresholds


def load_summary(path: Path) -> Summary:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise BadInputError(f"{path}: {error}") from error
    if not isinstance(raw, dict) or raw.get("schema") != 1:  # pyright: ignore[reportUnknownMemberType]
        raise BadInputError(f"{path}: not a schema 1 quick summary (python run.py --quick)")
    return Summary(
        label=str(raw["label"]),  # pyright: ignore[reportUnknownArgumentType]
        workload=raw["workload"],  # pyright: ignore[reportUnknownArgumentType]
        median={str(metric): float(value) for metric, value in raw["median"].items()},  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType, reportUnknownArgumentType]
        runs=[{str(metric): float(value) for metric, value in run.items()} for run in raw["runs"]],  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType, reportUnknownArgumentType]
        failed_runs=int(raw.get("failed_runs", 0)),  # pyright: ignore[reportUnknownArgumentType, reportUnknownMemberType]
    )


def spread_pct(runs: list[dict[str, float]], metric: str) -> float:
    """Half the min-to-max range as a share of the median: how far one rep strays from the middle."""
    values = [run[metric] for run in runs if metric in run]
    if len(values) < 2:  # noqa: PLR2004
        return 0.0
    median = statistics.median(values)
    if median == 0:
        return 0.0
    return (max(values) - min(values)) / 2 / abs(median) * 100


def gate_status(limit: Threshold | None, base_value: float, head_value: float, change_pct: float) -> str:
    if limit is None:
        return "info"

    worse_pct = change_pct if limit.better == "lower" else -change_pct
    is_measurable = abs(head_value - base_value) > limit.min_delta

    if is_measurable and worse_pct > limit.max_regression_pct:
        return "REGRESSED"
    if is_measurable and -worse_pct > limit.max_regression_pct:
        return "improved"
    return "ok"


def compare(base: Summary, head: Summary, thresholds: dict[str, Threshold]) -> list[Row]:
    keys = ("scenario", "events", "guilds", "members")
    if any(base.workload.get(key) != head.workload.get(key) for key in keys):
        raise BadInputError(f"the summaries ran different workloads: {base.workload} vs {head.workload}")

    missing = [metric for metric in thresholds if metric not in base.median or metric not in head.median]
    if missing:
        raise BadInputError(f"gated metrics missing from a summary: {', '.join(missing)}")

    rows: list[Row] = []
    for metric in [
        *thresholds,
        *(metric for metric in head.median if metric not in thresholds and metric in base.median),
    ]:
        base_value = base.median[metric]
        head_value = head.median[metric]
        change = 0.0 if base_value == 0 else (head_value - base_value) / abs(base_value) * 100
        noise = max(spread_pct(base.runs, metric), spread_pct(head.runs, metric))
        limit = thresholds.get(metric)
        status = gate_status(limit, base_value, head_value, change)
        rows.append(Row(metric, base_value, head_value, change, noise, limit, status))
    return rows


def fmt(value: float) -> str:
    if abs(value) >= 1000:  # noqa: PLR2004
        return f"{value:,.0f}"
    if abs(value) < 10:  # noqa: PLR2004
        return f"{value:.3g}"
    return f"{value:.1f}"


def table(rows: list[Row], base: Summary, head: Summary) -> str:
    lines = [
        f"| metric | {base.label} | {head.label} | change | limit | noise | |",
        "| --- | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for row in rows:
        unit = f" {row.limit.unit}" if row.limit and row.limit.unit else ""
        if row.limit is None:
            limit = ""
        else:
            arrow = "-" if row.limit.better == "higher" else "+"
            limit = f"{arrow}{row.limit.max_regression_pct:g}%"
        status = f"**{row.status}**" if row.status == "REGRESSED" else row.status
        lines.append(
            f"| {row.metric} | {fmt(row.base)}{unit} | {fmt(row.head)}{unit} | {row.change_pct:+.1f}% | {limit} "
            f"| +/-{row.noise_pct:.1f}% | {status} |"
        )
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("base", type=Path)
    parser.add_argument("head", type=Path)
    parser.add_argument("--thresholds", type=Path, default=HERE / "thresholds.toml")
    args = parser.parse_args()
    try:
        thresholds = load_thresholds(args.thresholds)
        base, head = load_summary(args.base), load_summary(args.head)
        rows = compare(base, head, thresholds)
    except BadInputError as error:
        print(f"compare.py: {error}", file=sys.stderr)
        return 2

    regressed = [row.metric for row in rows if row.status == "REGRESSED"]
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
