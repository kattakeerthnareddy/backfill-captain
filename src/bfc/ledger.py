"""Durable chunk ledger on SQLite (stdlib, transactional, boring on purpose).

The ledger is the source of truth for chunk state and window leases:

- states: pending -> running -> succeeded | failed (failed retries back
  through running until max_attempts)
- crash safety: a running chunk carries a lease deadline; a chunk whose
  lease expired is treated as crashed and becomes claimable again
- collision safety: window leases are shared with live incremental loads,
  so a backfill cannot write a window a live load holds, and vice versa

Why SQLite over DuckDB here (docs/adr/0001): the ledger needs many small
transactional writes from concurrent workers, which is OLTP shape, not
OLAP. WAL mode gives concurrent readers plus a single writer with real
durability, and it ships in the standard library.
"""

from __future__ import annotations

import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path

from .planner import Chunk

SCHEMA = """
CREATE TABLE IF NOT EXISTS chunks (
    chunk_id TEXT PRIMARY KEY,
    job TEXT NOT NULL,
    window_start TEXT NOT NULL,
    window_end TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    lease_until REAL,
    worker TEXT,
    last_error TEXT,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_chunks_job_state ON chunks (job, state);
CREATE TABLE IF NOT EXISTS window_leases (
    job TEXT NOT NULL,
    window_start TEXT NOT NULL,
    window_end TEXT NOT NULL,
    holder TEXT NOT NULL,
    lease_until REAL NOT NULL,
    PRIMARY KEY (job, window_start, window_end)
);
"""


class LedgerError(RuntimeError):
    pass


@dataclass
class ChunkRow:
    chunk_id: str
    state: str
    attempts: int
    worker: str | None
    last_error: str | None


class Ledger:
    def __init__(self, path: str | Path, lease_seconds: float = 60.0):
        self.path = str(path)
        self.lease_seconds = lease_seconds
        con = self._connect()
        with con:
            con.executescript(SCHEMA)
        con.close()

    def _connect(self) -> sqlite3.Connection:
        con = sqlite3.connect(self.path, timeout=30.0)
        con.execute("PRAGMA journal_mode=WAL")
        con.execute("PRAGMA synchronous=NORMAL")
        return con

    def register(self, chunks: list[Chunk]) -> int:
        """Insert chunks that are not already present. Returns newly added count."""
        con = self._connect()
        added = 0
        with con:
            for c in chunks:
                cur = con.execute(
                    "INSERT OR IGNORE INTO chunks"
                    " (chunk_id, job, window_start, window_end, state, updated_at)"
                    " VALUES (?, ?, ?, ?, 'pending', ?)",
                    (c.chunk_id, c.job, c.window_start.isoformat(),
                     c.window_end.isoformat(), time.time()),
                )
                added += cur.rowcount
        con.close()
        return added

    def claim_next(
        self, job: str, worker: str, max_attempts: int = 3,
        exclude: tuple[str, ...] = (),
    ) -> dict | None:
        """Atomically claim one runnable chunk: pending, retryable failed, or
        running with an expired lease (crashed worker). `exclude` lets a
        draining worker skip chunks it has already deferred this run."""
        con = self._connect()
        now = time.time()
        placeholders = ",".join("?" for _ in exclude) or "''"
        try:
            with con:
                row = con.execute(
                    f"""
                    SELECT chunk_id, job, window_start, window_end, attempts FROM chunks
                    WHERE job = ? AND chunk_id NOT IN ({placeholders}) AND (
                        state = 'pending'
                        OR (state = 'failed' AND attempts < ?)
                        OR (state = 'running' AND lease_until < ?)
                    )
                    ORDER BY window_start LIMIT 1
                    """,
                    (job, *exclude, max_attempts, now),
                ).fetchone()
                if row is None:
                    return None
                chunk_id, job_, ws, we, attempts = row
                updated = con.execute(
                    """
                    UPDATE chunks SET state = 'running', attempts = attempts + 1,
                        lease_until = ?, worker = ?, updated_at = ?
                    WHERE chunk_id = ? AND (
                        state = 'pending'
                        OR (state = 'failed' AND attempts < ?)
                        OR (state = 'running' AND lease_until < ?)
                    )
                    """,
                    (now + self.lease_seconds, worker, now, chunk_id, max_attempts, now),
                ).rowcount
                if updated == 0:
                    return None  # lost the race; caller retries
                return {"chunk_id": chunk_id, "job": job_, "window_start": ws,
                        "window_end": we, "attempt": attempts + 1}
        finally:
            con.close()

    def claim_specific(self, chunk_id: str, worker: str, max_attempts: int = 3) -> bool:
        """Atomically claim one specific chunk if it is runnable.

        For adapters (Airflow mapped tasks) where each task instance owns a
        known chunk, unlike claim_next's queue semantics."""
        con = self._connect()
        now = time.time()
        try:
            with con:
                updated = con.execute(
                    """
                    UPDATE chunks SET state = 'running', attempts = attempts + 1,
                        lease_until = ?, worker = ?, updated_at = ?
                    WHERE chunk_id = ? AND (
                        state = 'pending'
                        OR (state = 'failed' AND attempts < ?)
                        OR (state = 'running' AND lease_until < ?)
                    )
                    """,
                    (now + self.lease_seconds, worker, now, chunk_id, max_attempts, now),
                ).rowcount
                return updated == 1
        finally:
            con.close()

    def defer(self, chunk_id: str) -> None:
        """Return a claimed chunk to pending WITHOUT consuming an attempt.

        Used when a window collision (live load holds the lease) blocks the
        chunk: a collision is contention, not a failure, and must not burn
        the retry budget. Found the hard way: recording collisions as
        failures let a long-running live load exhaust max_attempts and
        permanently strand the chunk."""
        con = self._connect()
        with con:
            con.execute(
                "UPDATE chunks SET state = 'pending', attempts = MAX(attempts - 1, 0),"
                " lease_until = NULL, worker = NULL, updated_at = ?"
                " WHERE chunk_id = ? AND state = 'running'",
                (time.time(), chunk_id),
            )
        con.close()

    def heartbeat(self, chunk_id: str) -> None:
        con = self._connect()
        with con:
            con.execute(
                "UPDATE chunks SET lease_until = ?, updated_at = ?"
                " WHERE chunk_id = ? AND state = 'running'",
                (time.time() + self.lease_seconds, time.time(), chunk_id),
            )
        con.close()

    def finish(self, chunk_id: str, ok: bool, error: str | None = None) -> None:
        con = self._connect()
        with con:
            con.execute(
                "UPDATE chunks SET state = ?, last_error = ?, updated_at = ?,"
                " lease_until = NULL WHERE chunk_id = ?",
                ("succeeded" if ok else "failed", error, time.time(), chunk_id),
            )
        con.close()

    def counts(self, job: str) -> dict[str, int]:
        con = self._connect()
        rows = con.execute(
            "SELECT state, COUNT(*) FROM chunks WHERE job = ? GROUP BY state", (job,)
        ).fetchall()
        con.close()
        return dict(rows)

    def rows(self, job: str) -> list[ChunkRow]:
        con = self._connect()
        rows = con.execute(
            "SELECT chunk_id, state, attempts, worker, last_error FROM chunks"
            " WHERE job = ? ORDER BY window_start", (job,)
        ).fetchall()
        con.close()
        return [ChunkRow(*r) for r in rows]

    # ---- window leases (collision safety with live loads) ----

    def acquire_window_lease(
        self, job: str, window_start: str, window_end: str, holder: str,
        seconds: float | None = None,
    ) -> bool:
        """True if the lease was acquired; False if a live holder has it."""
        con = self._connect()
        now = time.time()
        until = now + (seconds if seconds is not None else self.lease_seconds)
        try:
            with con:
                existing = con.execute(
                    "SELECT holder, lease_until FROM window_leases"
                    " WHERE job = ? AND window_start = ? AND window_end = ?",
                    (job, window_start, window_end),
                ).fetchone()
                if existing is not None:
                    holder_, lease_until = existing
                    if lease_until >= now and holder_ != holder:
                        return False
                    con.execute(
                        "UPDATE window_leases SET holder = ?, lease_until = ?"
                        " WHERE job = ? AND window_start = ? AND window_end = ?",
                        (holder, until, job, window_start, window_end),
                    )
                    return True
                con.execute(
                    "INSERT INTO window_leases VALUES (?, ?, ?, ?, ?)",
                    (job, window_start, window_end, holder, until),
                )
                return True
        finally:
            con.close()

    def release_window_lease(
        self, job: str, window_start: str, window_end: str, holder: str
    ) -> None:
        con = self._connect()
        with con:
            con.execute(
                "DELETE FROM window_leases WHERE job = ? AND window_start = ?"
                " AND window_end = ? AND holder = ?",
                (job, window_start, window_end, holder),
            )
        con.close()
