import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timedelta

import duckdb

from bfc.demo_task import ensure_target, make_task
from bfc.executor import run_job
from bfc.ledger import Ledger
from bfc.planner import plan


def setup_job(tmp_path, days=20):
    ledger = Ledger(tmp_path / "ledger.db", lease_seconds=0.5)
    chunks = plan("j", datetime(2025, 1, 1), datetime(2025, 1, 1) + timedelta(days=days),
                  timedelta(days=1))
    ledger.register(chunks)
    db = str(tmp_path / "wh.duckdb")
    ensure_target(db)
    return ledger, db, days


def verify(db, days, rows_per_day=50):
    con = duckdb.connect(db)
    total, distinct_days, dupes = con.execute(
        """
        SELECT COUNT(*), COUNT(DISTINCT event_date),
               (SELECT COUNT(*) FROM (SELECT event_date, event_id FROM fct_events
                GROUP BY 1, 2 HAVING COUNT(*) > 1))
        FROM fct_events
        """
    ).fetchone()
    assert total == days * rows_per_day
    assert distinct_days == days
    assert dupes == 0


def test_clean_run_loads_every_window_exactly_once(tmp_path):
    ledger, db, days = setup_job(tmp_path)
    stats = run_job(ledger, "j", make_task(db, rows_per_day=50))
    assert stats.succeeded == days and stats.failed == 0
    verify(db, days)


def test_injected_failure_retries_and_converges(tmp_path):
    ledger, db, days = setup_job(tmp_path)
    task = make_task(db, rows_per_day=50, fail_windows={"2025-01-05T00:00:00"})
    stats = run_job(ledger, "j", task)
    assert stats.failed == 1  # first attempt crashed
    assert ledger.counts("j") == {"succeeded": days}
    verify(db, days)


def test_rerun_after_completion_is_a_noop(tmp_path):
    ledger, db, days = setup_job(tmp_path)
    run_job(ledger, "j", make_task(db, rows_per_day=50))
    stats2 = run_job(ledger, "j", make_task(db, rows_per_day=50))
    assert stats2.attempts == 0
    verify(db, days)


def test_collision_with_live_load_defers_chunk(tmp_path):
    ledger, db, days = setup_job(tmp_path)
    # live load holds one window with a long lease
    ledger.acquire_window_lease("j", "2025-01-03T00:00:00", "2025-01-04T00:00:00",
                                holder="live-load", seconds=60)
    stats = run_job(ledger, "j", make_task(db, rows_per_day=50),
                    collision_wait_s=0.01, collision_retries=2)
    assert stats.skipped_collisions >= 1
    counts = ledger.counts("j")
    assert counts.get("succeeded") == days - 1
    # live load finishes; resume completes the held window
    ledger.release_window_lease("j", "2025-01-03T00:00:00", "2025-01-04T00:00:00",
                                holder="live-load")
    run_job(ledger, "j", make_task(db, rows_per_day=50))
    assert ledger.counts("j") == {"succeeded": days}
    verify(db, days)


KILL_SCRIPT = """
import sys
from datetime import datetime, timedelta
from bfc.demo_task import ensure_target, make_task
from bfc.executor import run_job
from bfc.ledger import Ledger
from bfc.planner import plan

ledger_path, db = sys.argv[1], sys.argv[2]
ledger = Ledger(ledger_path, lease_seconds=0.5)
chunks = plan("j", datetime(2025, 1, 1), datetime(2025, 1, 21), timedelta(days=1))
ledger.register(chunks)
ensure_target(db)

base = make_task(db, rows_per_day=50)
count = 0
def slow_task(job, ws, we):
    global count
    count += 1
    base(job, ws, we)
    print(f"done {ws}", flush=True)

run_job(ledger, "j", slow_task)
"""


def test_sigkill_mid_run_then_resume_is_exactly_once(tmp_path):
    """The hard guarantee: kill -9 the worker mid-backfill, resume from a
    fresh process, and the final table is identical to an uninterrupted run."""
    script = tmp_path / "worker.py"
    script.write_text(KILL_SCRIPT)
    ledger_path = str(tmp_path / "ledger.db")
    db = str(tmp_path / "wh.duckdb")
    proc = subprocess.Popen(
        [sys.executable, str(script), ledger_path, db],
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
    )
    # wait for a few chunks to complete, then kill without warning
    done = 0
    while done < 5:
        line = proc.stdout.readline()
        if line.startswith("done"):
            done += 1
    os.kill(proc.pid, signal.SIGKILL)
    proc.wait()

    time.sleep(0.6)  # let the killed worker's lease expire
    ledger = Ledger(ledger_path, lease_seconds=0.5)
    stats = run_job(ledger, "j", make_task(db, rows_per_day=50), worker="resumer")
    assert stats.succeeded >= 1
    assert ledger.counts("j") == {"succeeded": 20}
    verify(db, 20)
