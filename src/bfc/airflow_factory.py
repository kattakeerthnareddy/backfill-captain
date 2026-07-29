"""Airflow DAG factory: expose a backfill job as a DAG with one mapped task
per chunk.

The orchestrator core is deliberately Airflow-agnostic; this module is the
adapter. Chunks come from the same planner, state lives in the same ledger,
so a backfill started from the CLI can be finished from Airflow and vice
versa. Requires apache-airflow-core (the `airflow` extra).
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Callable

from .executor import Task
from .ledger import Ledger
from .planner import Chunk, plan


def execute_chunk(
    ledger_path: str, job: str, chunk: Chunk, task_fn: Task, max_attempts: int = 3
) -> str:
    """The body of one mapped task instance, kept Airflow-free so it is
    directly unit-testable. Claims its specific chunk, takes the window
    lease, runs the task, records the outcome."""
    ledger = Ledger(ledger_path)
    ws = chunk.window_start.isoformat()
    we = chunk.window_end.isoformat()
    worker = f"airflow-{chunk.chunk_id}"
    if not ledger.claim_specific(chunk.chunk_id, worker, max_attempts=max_attempts):
        return chunk.chunk_id  # already done or exhausted; idempotent no-op
    if not ledger.acquire_window_lease(job, ws, we, holder=worker):
        ledger.defer(chunk.chunk_id)
        raise RuntimeError("window held by live load; Airflow retry will re-run")
    try:
        task_fn(job, ws, we)
    except Exception as exc:
        ledger.finish(chunk.chunk_id, ok=False, error=repr(exc))
        raise
    else:
        ledger.finish(chunk.chunk_id, ok=True)
        return chunk.chunk_id
    finally:
        ledger.release_window_lease(job, ws, we, holder=worker)


def build_backfill_dag(
    dag_id: str,
    job: str,
    start: datetime,
    end: datetime,
    window: timedelta,
    ledger_path: str,
    task_factory: Callable[[], Task],
    max_attempts: int = 3,
):
    """Return an Airflow DAG that runs the backfill via dynamic task mapping."""
    # airflow.sdk is the Task SDK surface in Airflow 3.x and the only
    # non-deprecated home for DAG and task: importing them from
    # airflow.decorators / airflow.models.dag raises DeprecatedImportWarning
    # on 3.3+ and is slated for removal. Deferred to call time so the core
    # library imports with Airflow absent (ci/assert_core_has_no_airflow.py).
    from airflow.sdk import DAG
    from airflow.sdk import task as airflow_task

    chunks = plan(job, start, end, window)

    with DAG(dag_id=dag_id, schedule=None, catchup=False, tags=["backfill-captain"]) as dag:

        @airflow_task
        def register_chunks() -> list[str]:
            ledger = Ledger(ledger_path)
            ledger.register(chunks)
            # Only surface chunks that still need work: succeeded chunks
            # from a previous (CLI or Airflow) run are not re-mapped.
            runnable = [
                r.chunk_id for r in ledger.rows(job) if r.state != "succeeded"
            ]
            return runnable

        @airflow_task
        def run_chunk(chunk_id: str) -> str:
            chunk = {c.chunk_id: c for c in chunks}[chunk_id]
            return execute_chunk(ledger_path, job, chunk, task_factory(),
                                 max_attempts=max_attempts)

        run_chunk.expand(chunk_id=register_chunks())

    return dag
