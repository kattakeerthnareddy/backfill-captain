"""DAG factory tests. Skipped cleanly when apache-airflow-core is absent,
so the core library's CI does not require Airflow; the airflow extra does."""

from datetime import datetime, timedelta

import pytest

airflow = pytest.importorskip("airflow")

from bfc.airflow_factory import build_backfill_dag  # noqa: E402
from bfc.demo_task import ensure_target, make_task  # noqa: E402


def test_dag_builds_with_expected_structure(tmp_path):
    db = str(tmp_path / "wh.duckdb")
    ensure_target(db)
    dag = build_backfill_dag(
        dag_id="backfill_demo",
        job="j",
        start=datetime(2025, 1, 1),
        end=datetime(2025, 1, 8),
        window=timedelta(days=1),
        ledger_path=str(tmp_path / "ledger.db"),
        task_factory=lambda: make_task(db, rows_per_day=10),
    )
    assert dag.dag_id == "backfill_demo"
    assert set(dag.task_ids) == {"register_chunks", "run_chunk"}
    run_chunk = dag.get_task("run_chunk")
    # run_chunk must be dynamically mapped over the chunk list
    assert run_chunk.is_mapped
    register = dag.get_task("register_chunks")
    assert register.downstream_task_ids == {"run_chunk"}


def test_dag_tags_and_schedule(tmp_path):
    dag = build_backfill_dag(
        dag_id="d2", job="j", start=datetime(2025, 1, 1), end=datetime(2025, 1, 3),
        window=timedelta(days=1), ledger_path=str(tmp_path / "l.db"),
        task_factory=lambda: (lambda job, ws, we: None),
    )
    assert "backfill-captain" in dag.tags
    # schedule=None means manual-trigger only, i.e. a NullTimetable.
    # Assert on the class name, not timetable.summary: that attribute exists
    # on Airflow 3.0 but was removed by 3.3, and a test that pins an
    # internal accessor breaks on upgrade while the behaviour is unchanged.
    assert type(dag.timetable).__name__ == "NullTimetable"


def test_execute_chunk_success_and_idempotent_noop(tmp_path):
    from datetime import datetime, timedelta

    import duckdb

    from bfc.airflow_factory import execute_chunk
    from bfc.ledger import Ledger
    from bfc.planner import plan

    ledger_path = str(tmp_path / "l.db")
    db = str(tmp_path / "wh.duckdb")
    ensure_target(db)
    chunks = plan("j", datetime(2025, 1, 1), datetime(2025, 1, 3), timedelta(days=1))
    Ledger(ledger_path).register(chunks)
    task = make_task(db, rows_per_day=10)

    assert execute_chunk(ledger_path, "j", chunks[0], task) == chunks[0].chunk_id
    # second call is a no-op (already succeeded), table unchanged
    assert execute_chunk(ledger_path, "j", chunks[0], task) == chunks[0].chunk_id
    con = duckdb.connect(db)
    assert con.execute("SELECT COUNT(*) FROM fct_events").fetchone()[0] == 10


def test_execute_chunk_collision_defers_without_burning_attempt(tmp_path):
    from datetime import datetime, timedelta

    import pytest as _pytest

    from bfc.airflow_factory import execute_chunk
    from bfc.ledger import Ledger
    from bfc.planner import plan

    ledger_path = str(tmp_path / "l.db")
    chunks = plan("j", datetime(2025, 1, 1), datetime(2025, 1, 2), timedelta(days=1))
    ledger = Ledger(ledger_path)
    ledger.register(chunks)
    ws = chunks[0].window_start.isoformat()
    we = chunks[0].window_end.isoformat()
    ledger.acquire_window_lease("j", ws, we, holder="live-load", seconds=60)
    with _pytest.raises(RuntimeError, match="window held"):
        execute_chunk(ledger_path, "j", chunks[0], lambda j, a, b: None)
    row = ledger.rows("j")[0]
    assert row.state == "pending" and row.attempts == 0
