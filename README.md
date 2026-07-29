# backfill-captain

**Idempotent backfill orchestrator: chunked date-range backfills with a durable ledger, crash-safe resume proven by a SIGKILL test, collision leases against live loads, and an Airflow DAG factory. Orchestration overhead: 0.24 to 1.7 ms per chunk.**

![CI](https://github.com/kattakeerthnareddy/backfill-captain/actions/workflows/ci.yml/badge.svg)
![coverage](https://img.shields.io/badge/coverage-95%25-brightgreen)
![license](https://img.shields.io/badge/license-MIT-blue)
![guarantee](https://img.shields.io/badge/SIGKILL%20mid--run-resume%20is%20exactly--once-informational)

## What this solves

- Backfills die at 60% and someone re-runs them from zero, duplicating half the data; here a durable ledger plus idempotent chunk writes make "kill -9, then re-run" produce a table bit-identical to an uninterrupted run, and a test proves it.
- Backfills collide with the live incremental load on the same table and both write the same window; window leases make the backfill defer instead of double-writing, without burning its retry budget on contention.
- Orchestration frameworks are heavy for a one-shot backfill; this is a library plus CLI that also ships an Airflow DAG factory, so a backfill started from a laptop can be finished by the scheduler against the same ledger.

## Why this exists

Every analytics team eventually re-loads history: a bug in a transform, a new column, a late source. The naive loop (`for day in range: load(day)`) has no memory, so any failure means starting over or hand-editing the range, and no protection against the nightly incremental job writing the same partition mid-backfill.

backfill-captain plans a date range into deterministic chunks (chunk id = hash of job + window, so re-planning never duplicates), records them in a SQLite ledger, and drains them with lease-based claims: a chunk claimed by a worker that dies simply has its lease expire and becomes claimable again. Paired with the idempotent write pattern (delete-then-insert of the chunk's window in one transaction, demonstrated by the bundled demo task), at-least-once execution becomes exactly-once results (ADR-0002). Window leases shared with live loads provide collision safety, and a deferred collision does not consume the chunk's retry budget.

The Airflow adapter exposes the same ledger as a DAG with one dynamically mapped task per chunk; because state lives in the ledger, CLI and Airflow runs interleave safely.

## Architecture

```mermaid
flowchart LR
    P["planner<br/>deterministic chunks from date range"] --> L[("SQLite ledger<br/>states + leases + attempts")]
    L --> E["executor drain loop<br/>claim, window lease, run, record"]
    E --> T["task (idempotent per window)<br/>delete-then-insert demo load"]
    T --> W[("DuckDB warehouse<br/>fct_events")]
    LIVE["live incremental load"] -. "window leases<br/>collision safety" .-> L
    AF["Airflow DAG factory<br/>mapped task per chunk"] --> L
```

## Tech stack

| Technology | Role in this project | Why chosen here |
|---|---|---|
| Python 3.10+ | Planner, executor, ledger, CLI | Orchestration logic; no framework dependency in the core |
| SQLite (stdlib) | Durable chunk ledger and leases | OLTP shape: atomic claims as guarded UPDATEs, WAL durability, zero deployment (ADR-0001) |
| DuckDB | Demo warehouse target | Shows the idempotent window-write pattern against a real table |
| Typer | CLI (plan/run/status/verify) | Typed options, exit codes for CI |
| apache-airflow-core (extra, 3.x) | DAG factory adapter | Real mapped-task DAG, tested against 3.0.2 and 3.3.0; the core stays Airflow-free and CI proves it |
| pytest + pytest-cov | 25 tests, 94.97% measured coverage with the adapter, 97.48% on the core alone | Includes the SIGKILL resume proof and collision regressions |
| ruff + GitHub Actions | Two CI jobs, coverage gate at 90% in both | `core` installs without Airflow on 3.10 and 3.12 and asserts the absence; `airflow-adapter` installs the extra and exercises the DAG factory |

## Quickstart

Prerequisites: Python 3.10+, pip.

```bash
git clone https://github.com/kattakeerthnareddy/backfill-captain.git
cd backfill-captain
pip install -e ".[dev]"

# plan 100 daily chunks into the ledger (idempotent; re-plan adds nothing)
bfc plan --start 2025-01-01 --end 2025-04-11

# run with a deliberate crash injected at one window, then watch it retry
bfc run --crash-at 2025-02-15

# prove the table is exactly right: every day once, zero duplicates
bfc verify --start 2025-01-01 --end 2025-04-11

# run the tests (includes the SIGKILL resume proof)
pytest -q
```

Airflow integration (optional extra `pip install -e ".[airflow]"`):

```python
from bfc.airflow_factory import build_backfill_dag
dag = build_backfill_dag(
    dag_id="orders_backfill", job="orders", start=..., end=..., window=...,
    ledger_path="/data/ledger.db", task_factory=my_task_factory,
)
```

## Performance under load

Methodology: `python benchmark/run_benchmark.py`. Orchestrator overhead measured two ways: a no-op task isolates pure ledger cost, and a real 365-day demo backfill (2,000 rows/day into DuckDB) is run raw vs orchestrated. Hardware: 2 vCPU, 8 GB RAM container. Raw output: `benchmark/results/benchmark_results.json`.

| Plan size | Ledger overhead per chunk | Chunks/second (no-op task) |
|---|---|---|
| 100 chunks | 0.24 ms | 4,112 |
| 1,000 chunks | 0.66 ms | 1,514 |
| 5,000 chunks | 1.67 ms | 598 |

Real 365-day backfill: 11.7 s raw loop vs 13.3 s orchestrated, 13.8% overhead, in exchange for crash-safe resume, retries, and collision safety. Before the connection-reuse optimization the same numbers were ~25 ms/chunk and 39.4% (the before/after is its own commit).

Honest limits: per-chunk claim cost grows with plan size because each claim re-scans the runnable set; fine to ~100k chunks, then the claim query needs a covering index (ADR-0001). Overhead percentage depends entirely on chunk weight: heavier real-world chunks (minutes each) push orchestration below 0.1%.

## Architecture decisions

- [ADR-0001](docs/adr/0001-sqlite-ledger.md): SQLite for the ledger. The boring choice, with measured connection-reuse numbers and the exact trigger for graduating to Postgres.
- [ADR-0002](docs/adr/0002-at-least-once-plus-idempotent-writes.md): at-least-once execution plus idempotent writes instead of "exactly-once" machinery, with the SIGKILL test as the proof.

## Intentionally out of scope

- **Distributed multi-host workers.** WAL SQLite is safe for multi-process on one host; separate hosts need the ledger on shared Postgres. The Ledger class is the single seam; the trigger is the first backfill too big for one machine's workers.
- **Non-idempotent tasks** (emails, third-party API calls). The resume guarantee depends on idempotent effects; the README will not pretend otherwise.
- **Backpressure/rate control against the source.** Chunk windows bound blast radius; per-source throttling belongs in the task until a second source needs it.

## Security and compliance

- No credentials, no network in the core; the ledger is a local file, configuration is CLI flags.
- The ledger stores window boundaries and error strings, never row data; error strings are truncated task exceptions, so tasks should not embed secrets in exception messages.
- Airflow adapter inherits the deployment's own secrets model; the factory takes a task callable, never connection strings.

## Failure modes

| Failure | Detection | Behavior | Recovery |
|---|---|---|---|
| Worker crashes mid-chunk (SIGKILL) | Lease expiry | Chunk reclaimable; idempotent write makes the re-run safe | `bfc run` again; tested end to end |
| Task raises repeatedly | Attempt counter | Chunk parks as failed after max_attempts, run exits 1 | Fix the task; failed chunks retry on next run |
| Live load holds a window | Window lease check | Chunk deferred without burning an attempt, drain continues | Re-run after the live load finishes |
| Two workers race for one chunk | Guarded UPDATE in claim | Exactly one wins; loser claims the next chunk | None needed |
| Slow chunk outlives its lease | Lease expiry mid-run | Another worker may re-run it; idempotent write keeps results correct | Heartbeat from long tasks; lease duration configurable |
| Ledger file deleted | Plan re-registration | Chunks re-run from scratch; idempotent writes prevent duplication | Keep the ledger with the job, it is the job's memory |

## Hardest problem solved

The collision test failed in a way the design deserved: after a live load released its window, the deferred chunk could never complete. The executor had recorded each collision as a *failure*, and three collision passes consumed all three retry attempts, permanently stranding the chunk while the data it guarded went unloaded. The root cause was conceptual, not mechanical: contention is not failure, and a retry budget must measure the task's health, not the environment's traffic.

The fix adds a `defer` transition that returns a claimed chunk to pending without incrementing attempts, plus an exclusion list so the draining worker skips windows it has already deferred instead of spinning on them. The regression test claims and defers a chunk ten times (far past `max_attempts`) and asserts it is still claimable with a fresh attempt counter. A second, subtler catch from the same suite: the lease-extension test originally raced wall-clock sleeps against the lease and flaked under load; it now asserts on the persisted lease timestamp directly, a reminder that tests about time should read clocks, not race them.

## Future work

- Postgres ledger backend behind the existing Ledger interface, for multi-host workers.
- Chunk prioritization (newest-first backfills serve dashboards sooner; the ORDER BY is one line).
- A `bfc watch` TUI over the ledger for long backfills.
- Heartbeat helper for long-running tasks (currently the task author calls it).
- First metric to watch in real use: deferred-chunk age; a window deferred for hours means the live load and backfill schedules need separating.
