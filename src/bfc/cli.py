"""Typer CLI: plan, run (with optional injected crash), resume, status, verify."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

import duckdb
import typer

from .demo_task import ensure_target, make_task
from .executor import run_job
from .ledger import Ledger
from .log import get_logger
from .planner import plan

app = typer.Typer(add_completion=False, help="Idempotent backfill orchestrator")
logger = get_logger("bfc.cli")


def _parse_date(s: str) -> datetime:
    try:
        return datetime.fromisoformat(s)
    except ValueError as exc:
        raise typer.BadParameter(f"not an ISO date: {s}") from exc


@app.command("plan")
def plan_cmd(
    job: str = typer.Option("demo_backfill"),
    start: str = typer.Option("2025-01-01"),
    end: str = typer.Option("2025-04-11"),
    window_days: int = typer.Option(1),
    ledger: Path = typer.Option(Path("data/ledger.db")),
) -> None:
    """Register the chunk plan in the ledger (idempotent)."""
    ledger.parent.mkdir(parents=True, exist_ok=True)
    chunks = plan(job, _parse_date(start), _parse_date(end), timedelta(days=window_days))
    lg = Ledger(ledger)
    added = lg.register(chunks)
    typer.echo(f"planned {len(chunks)} chunks, {added} newly registered")


@app.command("run")
def run_cmd(
    job: str = typer.Option("demo_backfill"),
    ledger: Path = typer.Option(Path("data/ledger.db")),
    target_db: Path = typer.Option(Path("data/warehouse.duckdb")),
    rows_per_day: int = typer.Option(1000),
    crash_at: str = typer.Option(None, help="Window start ISO at which to crash once"),
    worker: str = typer.Option("worker-1"),
) -> None:
    """Drain runnable chunks. Re-run after a crash to resume; completed
    chunks are never redone."""
    ensure_target(str(target_db))
    fail = {crash_at + "T00:00:00"} if crash_at else set()
    task = make_task(str(target_db), rows_per_day=rows_per_day,
                     fail_windows={f for f in fail})
    lg = Ledger(ledger)
    stats = run_job(lg, job, task, worker=worker)
    typer.echo(
        f"succeeded={stats.succeeded} failed={stats.failed} "
        f"collisions={stats.skipped_collisions} attempts={stats.attempts}"
    )
    counts = lg.counts(job)
    typer.echo(f"ledger: {counts}")
    raise typer.Exit(code=0 if counts.get("failed", 0) == 0 else 1)


@app.command("status")
def status_cmd(
    job: str = typer.Option("demo_backfill"),
    ledger: Path = typer.Option(Path("data/ledger.db")),
) -> None:
    lg = Ledger(ledger)
    counts = lg.counts(job)
    typer.echo(f"{job}: {counts or 'no chunks registered'}")
    for r in lg.rows(job):
        if r.state != "succeeded":
            typer.echo(f"  {r.chunk_id} {r.state} attempts={r.attempts}"
                       f" err={r.last_error or '-'}")


@app.command("verify")
def verify_cmd(
    target_db: Path = typer.Option(Path("data/warehouse.duckdb")),
    start: str = typer.Option("2025-01-01"),
    end: str = typer.Option("2025-04-11"),
    rows_per_day: int = typer.Option(1000),
) -> None:
    """Check the loaded table: every day in range exactly once, no dupes."""
    con = duckdb.connect(str(target_db))
    days = (_parse_date(end) - _parse_date(start)).days
    total, distinct_days, dupes = con.execute(
        """
        SELECT COUNT(*), COUNT(DISTINCT event_date),
               (SELECT COUNT(*) FROM (
                   SELECT event_date, event_id FROM fct_events
                   GROUP BY 1, 2 HAVING COUNT(*) > 1))
        FROM fct_events WHERE event_date >= ? AND event_date < ?
        """,
        [start, end],
    ).fetchone()
    expected = days * rows_per_day
    ok = total == expected and distinct_days == days and dupes == 0
    typer.echo(f"rows={total} (expected {expected}), days={distinct_days}/{days},"
               f" duplicate (date,id) pairs={dupes}")
    typer.echo("Result: " + ("VERIFIED" if ok else "MISMATCH"))
    raise typer.Exit(code=0 if ok else 1)


if __name__ == "__main__":
    app()
