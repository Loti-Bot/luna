"""The ``luna-supervisor`` entry point, run as an operator would: real workers, commands on stdin.

test_cluster_mesh.py drives :class:`~luna.cluster.Supervisor` directly; this file covers the
command line around it.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

WORKER = Path(__file__).with_name("cluster_worker.py")


def supervisor(*args: str, stdin: str = "") -> subprocess.CompletedProcess[str]:
    env = {k: v for k, v in os.environ.items() if k not in {"DISCORD_TOKEN", "LUNA_CLUSTER_SECRET"}}
    env["PYTHONPATH"] = str(WORKER.parent.parent)
    return subprocess.run(  # noqa: S603 - fixed arguments
        [sys.executable, "-m", "luna.cluster", *args],
        input=stdin,
        capture_output=True,
        text=True,
        timeout=120,
        env=env,
        check=False,
    )


def test_runs_workers_answers_commands_and_stops_cleanly() -> None:
    result = supervisor(
        "--clusters",
        "2",
        "--shards",
        "4",
        "--max-concurrency",
        "1",
        "--",
        sys.executable,
        str(WORKER),
        stdin="status\n\nbogus\nstop\nstatus\n",
    )
    assert result.returncode == 0, result.stderr
    lines = result.stdout.splitlines()
    assert any(line.startswith("cluster 0 ") and "shards [0, 1]" in line for line in lines)
    assert any(line.startswith("cluster 1 ") and "shards [2, 3]" in line for line in lines)
    assert lines.count("commands: restart | reshard N | scale | status | health | stop") == 1
    assert len([line for line in lines if line.startswith("cluster 0 ")]) == 1, "nothing runs after stop"


def test_needs_a_worker_command() -> None:
    result = supervisor("--shards", "1", "--max-concurrency", "1")
    assert result.returncode == 2
    assert "give the worker command after --" in result.stderr


def test_without_a_token_the_shard_layout_must_be_given() -> None:
    result = supervisor("--", sys.executable, str(WORKER))
    assert result.returncode == 1
    assert "set DISCORD_TOKEN, or pass both --shards and --max-concurrency" in result.stderr
    autoscale = supervisor("--autoscale", "--", sys.executable, str(WORKER))
    assert "--autoscale needs DISCORD_TOKEN" in autoscale.stderr
