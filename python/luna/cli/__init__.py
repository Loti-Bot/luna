"""The ``luna`` command line: ``new``, ``doctor``, ``commands`` and the cluster ``supervisor``/``node``.

Stdlib only (argparse), so it adds nothing to a bot's dependencies.
"""

from __future__ import annotations

from luna.cli.main import main, run

__all__ = ("main", "run")
