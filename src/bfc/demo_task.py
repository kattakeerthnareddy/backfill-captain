"""Demo workload: an idempotent per-window load into a DuckDB 'warehouse'.

The write pattern is the whole point: DELETE the window, then INSERT the
window, inside one transaction. Re-running a chunk after a crash produces
identical results instead of duplicates. A configurable failure injector
crashes the task on chosen windows to prove resume works.
"""

from __future__ import annotations

import duckdb


class InjectedFailure(RuntimeError):
    """Deliberate crash used to prove crash-safe resume."""


def ensure_target(db_path: str) -> None:
    con = duckdb.connect(db_path)
    con.execute(
        "CREATE TABLE IF NOT EXISTS fct_events"
        " (event_date DATE, event_id BIGINT, value DOUBLE)"
    )
    con.close()


def make_task(db_path: str, rows_per_day: int = 1000, fail_windows: set[str] | None = None):
    """Build the task callable. fail_windows holds window_start ISO strings
    that must raise once (the injector clears each after it fires)."""
    pending_failures = set(fail_windows or set())

    def task(job: str, window_start: str, window_end: str) -> None:
        if window_start in pending_failures:
            pending_failures.discard(window_start)
            raise InjectedFailure(f"injected crash at {window_start}")
        con = duckdb.connect(db_path)
        try:
            con.execute("BEGIN")
            con.execute(
                "DELETE FROM fct_events WHERE event_date >= ? AND event_date < ?",
                [window_start, window_end],
            )
            con.execute(
                """
                INSERT INTO fct_events
                SELECT CAST(? AS DATE), r.range,
                       (hash(?, r.range) % 10000) / 100.0
                FROM range(1, ? + 1) r
                """,
                [window_start, window_start, rows_per_day],
            )
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        finally:
            con.close()

    return task
