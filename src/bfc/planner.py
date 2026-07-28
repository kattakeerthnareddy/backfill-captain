"""Deterministic chunk planning.

A backfill is a job name plus a half-open date range [start, end) cut into
fixed windows. The chunk id is a hash of (job, window), so the same plan
always produces the same ids: that determinism is what makes the ledger
idempotent across planner reruns.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime, timedelta


class PlanError(ValueError):
    """Raised for invalid ranges or window sizes."""


@dataclass(frozen=True)
class Chunk:
    chunk_id: str
    job: str
    window_start: datetime
    window_end: datetime


def chunk_id(job: str, start: datetime, end: datetime) -> str:
    raw = f"{job}|{start.isoformat()}|{end.isoformat()}"
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


def plan(job: str, start: datetime, end: datetime, window: timedelta) -> list[Chunk]:
    if not job:
        raise PlanError("job name is required")
    if end <= start:
        raise PlanError(f"end must be after start ({start} .. {end})")
    if window <= timedelta(0):
        raise PlanError("window must be positive")
    chunks: list[Chunk] = []
    cursor = start
    while cursor < end:
        upper = min(cursor + window, end)
        chunks.append(Chunk(chunk_id(job, cursor, upper), job, cursor, upper))
        cursor = upper
    return chunks
