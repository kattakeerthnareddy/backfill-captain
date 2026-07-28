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
from .planner import plan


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
    from airflow.decorators import task as airflow_task
    from airflow.models.dag import DAG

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
            ledger = Ledger(ledger_path)
            chunk = {c.chunk_id: c for c in chunks}[chunk_id]
            ws = chunk.window_start.isoformat()
            we = chunk.window_end.isoformat()
            worker = f"airflow-{chunk_id}"
            if not ledger.claim_specific(chunk_id, worker, max_attempts=max_attempts):
                return chunk_id  # already done or exhausted; idempotent no-op
            if not ledger.acquire_window_lease(job, ws, we, holder=worker):
                ledger.finish(chunk_id, ok=False, error="window-held-by-live-load")
                raise RuntimeError("window held by live load; Airflow retry will re-run")
            try:
                task_factory()(job, ws, we)
            except Exception as exc:
                ledger.finish(chunk_id, ok=False, error=repr(exc))
                raise
            else:
                ledger.finish(chunk_id, ok=True)
                return chunk_id
            finally:
                ledger.release_window_lease(job, ws, we, holder=worker)

        run_chunk.expand(chunk_id=register_chunks())

    return dag
