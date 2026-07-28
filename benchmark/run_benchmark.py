"""Orchestration overhead benchmark.

The interesting number for an orchestrator is its own overhead: how much
does the ledger (claim, lease, finish per chunk, all durable SQLite writes)
add on top of the workload? Measured two ways:

1. No-op task: pure ledger + lease overhead, chunks/second at three plan
   sizes.
2. Demo load: a real 365-day backfill into DuckDB (delete+insert per
   window), with and without the orchestrator, so the overhead is a
   percentage of a real job.

Run: python benchmark/run_benchmark.py
Raw output: benchmark/results/benchmark_results.json
"""

from __future__ import annotations

import json
import platform
import sys
import tempfile
import time
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from bfc.demo_task import ensure_target, make_task  # noqa: E402
from bfc.executor import run_job  # noqa: E402
from bfc.ledger import Ledger  # noqa: E402
from bfc.planner import plan  # noqa: E402

RESULTS_DIR = Path(__file__).parent / "results"


def noop_overhead(n_chunks: int) -> dict:
    with tempfile.TemporaryDirectory() as tmp:
        ledger = Ledger(Path(tmp) / "l.db")
        chunks = plan("j", datetime(2020, 1, 1),
                      datetime(2020, 1, 1) + timedelta(hours=n_chunks),
                      timedelta(hours=1))
        ledger.register(chunks)
        t0 = time.perf_counter()
        stats = run_job(ledger, "j", lambda j, a, b: None)
        elapsed = time.perf_counter() - t0
        assert stats.succeeded == n_chunks
        return {
            "chunks": n_chunks,
            "total_s": round(elapsed, 3),
            "chunks_per_s": round(n_chunks / elapsed, 1),
            "overhead_ms_per_chunk": round(elapsed / n_chunks * 1000, 2),
        }


def real_backfill(days: int = 365, rows_per_day: int = 2000) -> dict:
    with tempfile.TemporaryDirectory() as tmp:
        # raw: the same idempotent load without any orchestration
        db_raw = str(Path(tmp) / "raw.duckdb")
        ensure_target(db_raw)
        task = make_task(db_raw, rows_per_day=rows_per_day)
        start = datetime(2024, 1, 1)
        t0 = time.perf_counter()
        for d in range(days):
            ws = (start + timedelta(days=d)).isoformat()
            we = (start + timedelta(days=d + 1)).isoformat()
            task("j", ws, we)
        raw_s = time.perf_counter() - t0

        # orchestrated
        db_orch = str(Path(tmp) / "orch.duckdb")
        ensure_target(db_orch)
        ledger = Ledger(Path(tmp) / "l.db")
        ledger.register(plan("j", start, start + timedelta(days=days),
                             timedelta(days=1)))
        t0 = time.perf_counter()
        stats = run_job(ledger, "j", make_task(db_orch, rows_per_day=rows_per_day))
        orch_s = time.perf_counter() - t0
        assert stats.succeeded == days
        return {
            "days": days,
            "rows_per_day": rows_per_day,
            "raw_s": round(raw_s, 3),
            "orchestrated_s": round(orch_s, 3),
            "overhead_pct": round((orch_s - raw_s) / raw_s * 100, 1),
        }


def main() -> None:
    RESULTS_DIR.mkdir(exist_ok=True)
    report = {
        "host": {"python": platform.python_version(),
                 "cpus": __import__("os").cpu_count()},
        "noop_overhead": [noop_overhead(n) for n in (100, 1000, 5000)],
        "real_backfill_365d": real_backfill(),
    }
    (RESULTS_DIR / "benchmark_results.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
