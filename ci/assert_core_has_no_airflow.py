"""Guard for the core CI job: the library must work with Airflow absent.

Two assertions, both load-bearing:

1. Airflow really is not installed, so the job is testing what it claims.
2. Every module imports anyway, including bfc.airflow_factory. The adapter
   defers its `from airflow...` imports into the DAG-builder function, so
   importing the module (and its unit-testable execute_chunk helper) must
   not require a scheduler. If someone hoists those imports to module
   level, this fails here rather than at a user's import.
"""

from __future__ import annotations

import importlib
import importlib.util
import sys

CORE_MODULES = [
    "bfc",
    "bfc.planner",
    "bfc.ledger",
    "bfc.executor",
    "bfc.demo_task",
    "bfc.cli",
    "bfc.airflow_factory",
]


def main() -> int:
    if importlib.util.find_spec("airflow") is not None:
        print("FAIL: airflow is installed; this job exists to prove the core "
              "runs without it", file=sys.stderr)
        return 1
    for name in CORE_MODULES:
        importlib.import_module(name)
    from bfc.airflow_factory import execute_chunk  # noqa: F401

    print(f"OK: {len(CORE_MODULES)} modules import with airflow absent")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
