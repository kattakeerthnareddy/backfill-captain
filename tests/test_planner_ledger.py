from datetime import datetime, timedelta

import pytest

from bfc.ledger import Ledger
from bfc.planner import Chunk, PlanError, plan


def test_plan_is_deterministic_and_covers_range():
    a = plan("j", datetime(2025, 1, 1), datetime(2025, 1, 11), timedelta(days=1))
    b = plan("j", datetime(2025, 1, 1), datetime(2025, 1, 11), timedelta(days=1))
    assert [c.chunk_id for c in a] == [c.chunk_id for c in b]
    assert len(a) == 10
    assert a[0].window_start == datetime(2025, 1, 1)
    assert a[-1].window_end == datetime(2025, 1, 11)
    # contiguous, no overlap
    for prev, nxt in zip(a, a[1:], strict=False):
        assert prev.window_end == nxt.window_start


def test_plan_final_partial_window_clamped():
    chunks = plan("j", datetime(2025, 1, 1), datetime(2025, 1, 10, 12), timedelta(days=4))
    assert chunks[-1].window_end == datetime(2025, 1, 10, 12)


def test_plan_validation():
    with pytest.raises(PlanError):
        plan("", datetime(2025, 1, 1), datetime(2025, 1, 2), timedelta(days=1))
    with pytest.raises(PlanError):
        plan("j", datetime(2025, 1, 2), datetime(2025, 1, 1), timedelta(days=1))
    with pytest.raises(PlanError):
        plan("j", datetime(2025, 1, 1), datetime(2025, 1, 2), timedelta(0))


@pytest.fixture()
def ledger(tmp_path):
    return Ledger(tmp_path / "ledger.db", lease_seconds=0.2)


def chunks10():
    return plan("j", datetime(2025, 1, 1), datetime(2025, 1, 11), timedelta(days=1))


def test_register_is_idempotent(ledger):
    cs = chunks10()
    assert ledger.register(cs) == 10
    assert ledger.register(cs) == 0


def test_claim_marks_running_and_succeeded_never_reclaimed(ledger):
    ledger.register(chunks10())
    claim = ledger.claim_next("j", "w1")
    assert claim is not None
    ledger.finish(claim["chunk_id"], ok=True)
    seen = {claim["chunk_id"]}
    while (c := ledger.claim_next("j", "w1")) is not None:
        assert c["chunk_id"] not in seen, "succeeded chunk reclaimed"
        seen.add(c["chunk_id"])
        ledger.finish(c["chunk_id"], ok=True)
    assert len(seen) == 10


def test_expired_lease_is_reclaimable_crash_simulation(ledger):
    import time

    ledger.register(chunks10())
    claim = ledger.claim_next("j", "w1")
    # worker "crashes": no finish, no heartbeat; lease is 0.2s
    assert ledger.claim_specific(claim["chunk_id"], "w2") is False  # still leased
    time.sleep(0.25)
    assert ledger.claim_specific(claim["chunk_id"], "w2") is True  # reclaimed


def test_heartbeat_extends_lease(ledger):
    import sqlite3
    import time

    ledger.register(chunks10())
    claim = ledger.claim_next("j", "w1")

    def lease_until():
        con = sqlite3.connect(ledger.path)
        val = con.execute("SELECT lease_until FROM chunks WHERE chunk_id = ?",
                          (claim["chunk_id"],)).fetchone()[0]
        con.close()
        return val

    before = lease_until()
    time.sleep(0.05)
    ledger.heartbeat(claim["chunk_id"])
    after = lease_until()
    assert after > before  # deterministic: no wall-clock racing against the lease


def test_failed_chunk_retries_until_max_attempts(ledger):
    cs = chunks10()[:1]
    ledger.register(cs)
    for attempt in range(1, 4):
        claim = ledger.claim_next("j", "w1", max_attempts=3)
        assert claim is not None, f"attempt {attempt} should be claimable"
        assert claim["attempt"] == attempt
        ledger.finish(claim["chunk_id"], ok=False, error="boom")
    assert ledger.claim_next("j", "w1", max_attempts=3) is None


def test_window_lease_blocks_other_holder(ledger):
    assert ledger.acquire_window_lease("j", "a", "b", holder="live-load")
    assert not ledger.acquire_window_lease("j", "a", "b", holder="backfill")
    ledger.release_window_lease("j", "a", "b", holder="live-load")
    assert ledger.acquire_window_lease("j", "a", "b", holder="backfill")


def test_window_lease_reentrant_for_same_holder(ledger):
    assert ledger.acquire_window_lease("j", "a", "b", holder="w")
    assert ledger.acquire_window_lease("j", "a", "b", holder="w")


def test_register_accepts_chunk_type():
    assert isinstance(chunks10()[0], Chunk)


def test_defer_does_not_burn_attempts(ledger):
    """Regression: a window collision must not consume the retry budget.
    Recording collisions as failures let a long-running live load exhaust
    max_attempts and permanently strand the chunk."""
    ledger.register(chunks10()[:1])
    for _ in range(10):  # far past max_attempts
        claim = ledger.claim_next("j", "w1", max_attempts=3)
        assert claim is not None, "deferred chunk became unclaimable"
        ledger.defer(claim["chunk_id"])
    claim = ledger.claim_next("j", "w1", max_attempts=3)
    assert claim is not None and claim["attempt"] == 1


def test_claim_next_exclusion(ledger):
    ledger.register(chunks10()[:2])
    first = ledger.claim_next("j", "w1")
    ledger.defer(first["chunk_id"])
    nxt = ledger.claim_next("j", "w1", exclude=(first["chunk_id"],))
    assert nxt is not None and nxt["chunk_id"] != first["chunk_id"]


def test_ledger_schema_reference_sql_in_sync():
    """sql/ledger_schema.sql is a generated copy for reviewers; drift from
    the Python source of truth fails here."""
    from pathlib import Path

    from bfc.ledger import SCHEMA

    ref = Path(__file__).resolve().parents[1] / "sql" / "ledger_schema.sql"
    assert SCHEMA.strip() in ref.read_text()
