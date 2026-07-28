"""Chunk execution loop: claim, lease a window, run the task, record the outcome.

The task is any callable taking (job, window_start_iso, window_end_iso).
Exactly-once *effect* comes from pairing this loop with idempotent chunk
writes (delete-then-insert per window, see demo_task), not from magic in
the orchestrator: the ledger guarantees at-least-once execution with
resume, and idempotent writes turn that into exactly-once results.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Callable

from .ledger import Ledger
from .log import ctx, get_logger

logger = get_logger("bfc.executor")

Task = Callable[[str, str, str], None]


@dataclass
class RunStats:
    succeeded: int = 0
    failed: int = 0
    skipped_collisions: int = 0
    attempts: int = 0
    errors: list[str] = field(default_factory=list)


def run_job(
    ledger: Ledger,
    job: str,
    task: Task,
    worker: str = "worker-1",
    max_attempts: int = 3,
    collision_wait_s: float = 0.05,
    collision_retries: int = 3,
) -> RunStats:
    """Drain runnable chunks for the job. Safe to call again after a crash:
    succeeded chunks are never re-claimed, expired running chunks are."""
    stats = RunStats()
    deferred: set[str] = set()
    while True:
        claim = ledger.claim_next(job, worker, max_attempts=max_attempts,
                                  exclude=tuple(deferred))
        if claim is None:
            break
        stats.attempts += 1
        cid = claim["chunk_id"]
        ws, we = claim["window_start"], claim["window_end"]
        got_lease = False
        for _ in range(collision_retries):
            if ledger.acquire_window_lease(job, ws, we, holder=worker):
                got_lease = True
                break
            time.sleep(collision_wait_s)
        if not got_lease:
            # A live load holds this window. Defer WITHOUT burning an
            # attempt (a collision is contention, not a failure), skip it
            # for the rest of this drain, and let a later run pick it up.
            ledger.defer(cid)
            deferred.add(cid)
            stats.skipped_collisions += 1
            logger.info("window held, chunk deferred", extra=ctx(chunk=cid, window=ws))
            continue
        try:
            task(job, ws, we)
        except Exception as exc:  # noqa: BLE001 - task failures are data, not crashes
            ledger.finish(cid, ok=False, error=repr(exc))
            stats.failed += 1
            stats.errors.append(f"{cid}: {exc!r}")
            logger.warning("chunk failed", extra=ctx(chunk=cid, attempt=claim["attempt"],
                                                     error=repr(exc)))
        else:
            ledger.finish(cid, ok=True)
            stats.succeeded += 1
        finally:
            ledger.release_window_lease(job, ws, we, holder=worker)
    logger.info(
        "run drained",
        extra=ctx(job=job, succeeded=stats.succeeded, failed=stats.failed,
                  collisions=stats.skipped_collisions, attempts=stats.attempts),
    )
    return stats
