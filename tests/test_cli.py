from typer.testing import CliRunner

from bfc.cli import app

runner = CliRunner()


def args(tmp_path, extra):
    return extra + [
        "--ledger", str(tmp_path / "ledger.db"),
    ]


def test_cli_full_lifecycle_with_crash_and_resume(tmp_path):
    ledger = str(tmp_path / "ledger.db")
    db = str(tmp_path / "wh.duckdb")
    r = runner.invoke(app, ["plan", "--start", "2025-01-01", "--end", "2025-01-11",
                            "--ledger", ledger])
    assert r.exit_code == 0 and "planned 10 chunks" in r.output

    # plan again: idempotent
    r = runner.invoke(app, ["plan", "--start", "2025-01-01", "--end", "2025-01-11",
                            "--ledger", ledger])
    assert "0 newly registered" in r.output

    r = runner.invoke(app, ["run", "--ledger", ledger, "--target-db", db,
                            "--rows-per-day", "20", "--crash-at", "2025-01-05"])
    assert r.exit_code == 0, r.output  # retried within the drain

    r = runner.invoke(app, ["status", "--ledger", ledger])
    assert "'succeeded': 10" in r.output

    r = runner.invoke(app, ["verify", "--target-db", db, "--start", "2025-01-01",
                            "--end", "2025-01-11", "--rows-per-day", "20"])
    assert r.exit_code == 0 and "VERIFIED" in r.output


def test_cli_bad_date_rejected(tmp_path):
    r = runner.invoke(app, ["plan", "--start", "not-a-date", "--ledger",
                            str(tmp_path / "l.db")])
    assert r.exit_code != 0
