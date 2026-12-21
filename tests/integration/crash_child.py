"""Child process for the hard-kill test: start a load and die mid-transaction.

Run as `python -m tests.integration.crash_child <dbname> <run_id> <checkpoint>`.
At the checkpoint it calls os._exit(9): no exception handling, no `finally`,
no rollback sent by Python, the closest a test can get to `kill -9` or a
machine losing power. PostgreSQL notices the dropped connection and discards the
open transaction on its own; the parent test then checks that nothing was kept.
"""

from __future__ import annotations

import os
import sys

from pipeline.config import load_settings
from pipeline.db import connect
from pipeline.run_pipeline import run_load


def main() -> None:
    dbname, run_id, checkpoint = sys.argv[1:4]
    settings = load_settings({**os.environ, "WAREHOUSE_DB": dbname})

    def die(point: str) -> None:
        if point == checkpoint:
            os._exit(9)

    with connect(settings) as conn:
        run_load(settings, conn, run_id, {}, fault=die)
    sys.exit("checkpoint never reached")  # the parent treats exit code 1 as a test failure


if __name__ == "__main__":
    main()
