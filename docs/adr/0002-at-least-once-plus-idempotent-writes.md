# ADR-0002: At-least-once execution plus idempotent writes, not "exactly-once" machinery

## Status

Accepted

## Context

A backfill orchestrator must survive worker crashes without duplicating
data. The seductive framing is "exactly-once execution"; the honest one is
that no orchestrator can guarantee a task runs exactly once when workers
can die between doing the work and recording it.

## Options considered

Two-phase commit between ledger and warehouse: heavy, and the warehouse
side of a backfill (bulk loads) rarely supports it cleanly. Exactly-once
claims via fencing tokens on every write: correct but demands the task
plumb tokens into every statement. At-least-once execution (lease-based
reclaim of crashed chunks) paired with idempotent chunk writes
(delete-then-insert of the chunk's window in one transaction): the re-run
of a half-finished chunk produces identical results, so duplicated
*execution* never becomes duplicated *data*.

## Decision

At-least-once plus idempotent writes. The guarantee that matters is tested
end to end: SIGKILL the worker mid-backfill, resume from a fresh process,
and the final table is bit-identical to an uninterrupted run (zero
duplicate (date, id) pairs, every window loaded once). Collisions with
live loads are handled by window leases, and a collision defers the chunk
without consuming its retry budget, because contention is not failure
(that distinction was a bug found by this repo's own test suite).

## Consequences

- The task author owns one obligation: writes must be idempotent per
  window. The demo task shows the delete-then-insert pattern; MERGE or
  partition overwrite work equally.
- Tasks with non-idempotent side effects (sending emails, calling
  non-idempotent APIs) are out of scope by design and the README says so.
- Lease duration trades crash-detection latency against false reclaims of
  slow chunks; long-running chunks must heartbeat.
