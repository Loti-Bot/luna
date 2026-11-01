"""Background work: loops that repeat on a fixed schedule, and jobs scheduled at runtime.

``@loop(minutes=5)`` runs code every five minutes for as long as the bot is live; see
:mod:`luna.tasks.loop`. ``bot.scheduler`` stores jobs the bot schedules as it runs, such as
reminders, temporary bans or giveaway endings, and runs each when it is due, across
restarts; see :mod:`luna.tasks.scheduler`.
"""

from __future__ import annotations

from luna.tasks.jobs import CogJob, Job, JobType, PayloadError, job
from luna.tasks.loop import CogLoop, Loop, Schedule, loop
from luna.tasks.scheduler import Scheduler
from luna.tasks.stores import FileStore, JobStore, MemoryStore, PartitionedStore, RedisStore, StoredJob

__all__ = (
    "CogJob",
    "CogLoop",
    "FileStore",
    "Job",
    "JobStore",
    "JobType",
    "Loop",
    "MemoryStore",
    "PartitionedStore",
    "PayloadError",
    "RedisStore",
    "Schedule",
    "Scheduler",
    "StoredJob",
    "job",
    "loop",
)
