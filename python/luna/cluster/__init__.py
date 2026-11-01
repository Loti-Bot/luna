"""Multi-process clusters with zero-downtime restarts and resharding. See :mod:`luna.cluster.supervisor`."""

from __future__ import annotations

from luna.cluster.autoscale import AutoScalePolicy, AutoScaler, ScaleDecision
from luna.cluster.supervisor import ClusterSpec, Supervisor, WorkerProcess
from luna.cluster.worker import WorkerBot, run_worker, supervised

__all__ = (
    "AutoScalePolicy",
    "AutoScaler",
    "ClusterSpec",
    "ScaleDecision",
    "Supervisor",
    "WorkerBot",
    "WorkerProcess",
    "run_worker",
    "supervised",
)
