"""Named crash points, so tests can kill a real `ghcn` process at the worst moments.

With GHCN_KILL_AT=<point> set, the process sends itself SIGKILL when it reaches that point, like `kill -9` or
the OOM killer: no exception handler or `finally` block runs. Tests then run the command again and check that
it recovers to the state an uninterrupted run reaches. Production never sets the variable.

Points:
  capture:downloaded     a generation is in staging, not yet verified or kept
  capture:promoted       a verified snapshot was renamed into place, but its check is not recorded
  capture:after:<n>      the first n partitions of the run are recorded, the rest not started
  publish:after_audit    the pending version and its audit rows are committed
  publish:after_manifest the manifest is written
  publish:marts_started  dbt is running in its child process (the child is left running)
  publish:after_marts    dbt finished and passed
  publish:after_swap     CURRENT names the new version, which is not yet marked published
  publish:rollback_files_removed  a rollback deleted the version's files but has not marked it rolled back
"""

from __future__ import annotations

import os
import signal

VARIABLE = "GHCN_KILL_AT"


def point(name: str) -> None:
    if os.environ.get(VARIABLE) == name:
        os.kill(os.getpid(), signal.SIGKILL)
