"""python profile_client.py <client.py> [client args...]: cProfile a bench client, print the top functions."""

import cProfile
import io
import os
import pstats
import sys
from pathlib import Path

script = Path(sys.argv[1]).resolve()
sys.argv = [str(script), *sys.argv[2:]]
_exit = os._exit
profiler = cProfile.Profile()


def report(code: int) -> None:
    profiler.disable()
    output = io.StringIO()
    pstats.Stats(profiler, stream=output).sort_stats(os.environ.get("SORT", "tottime")).print_stats(
        int(os.environ.get("TOP", "30"))
    )
    print(output.getvalue(), flush=True)
    _exit(code)


os._exit = report
profiler.enable()
# Running the client in this process is the point: cProfile only sees code executed here.
exec(compile(script.read_text(), str(script), "exec"), {"__name__": "__main__", "__file__": str(script)})  # noqa: S102
