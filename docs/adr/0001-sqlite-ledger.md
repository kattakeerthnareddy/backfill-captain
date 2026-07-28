# ADR-0001: SQLite for the chunk ledger

## Status

Accepted

## Context

The ledger records chunk state transitions and window leases: many small
transactional writes, read-modify-write claims that must be atomic under
concurrent workers, durability across process crashes (the whole point is
surviving a SIGKILL).

## Options considered

Postgres: the right answer at team scale, but it turns a CLI tool into a
deployment. DuckDB: superb at the analytical work in the sibling projects,
but its concurrency model (single writer process) and OLAP orientation are
the wrong shape for a lock table. Redis: fast leases, but "durable ledger"
and "restart-safe by default" are exactly where an in-memory store needs
careful configuration to not lie. SQLite in WAL mode: transactional,
durable, concurrent-reader single-writer, ships in the standard library.

## Decision

SQLite, the boring choice. Atomic claims are single UPDATE statements
guarded by the runnable predicate, so two workers racing for a chunk
resolve at the database, not in Python. One connection per Ledger instance
(a worker is a process; measured in benchmark/: per-call connection opens
cost ~25 ms per chunk, reuse cuts overhead to 0.24-1.67 ms).

## Consequences

- Multi-worker on one host works today (WAL, busy timeout 30 s). Workers
  on separate hosts need the ledger on a shared Postgres; the SQL is
  deliberately portable and the Ledger class is the single seam.
- Claim cost grows with plan size (1.67 ms/chunk at 5,000 chunks vs
  0.24 ms at 100) because each claim re-scans the runnable set ordered by
  window; acceptable to ~100k chunks, then the claim query needs a
  covering index on (job, state, window_start).
