"""Regression tests for data-correctness guarantees."""
import sqlite3

import pytest

from dataflow_guard.cli import main
from dataflow_guard.contracts import DataContract
from dataflow_guard.pipeline import GuardedPipeline


def contract(**extra):
    spec = dict(
        name="events",
        primary_key=["id"],
        columns=[
            {"name": "id", "data_type": "str"},
            {"name": "n", "data_type": "int"},
            {"name": "ok", "data_type": "bool", "nullable": True},
            {"name": "at", "data_type": "datetime", "nullable": True},
        ],
    )
    return DataContract(**{**spec, **extra})


def load(tmp_path, csv):
    data = tmp_path / "batch.csv"
    data.write_text(csv)
    pipeline = GuardedPipeline(contract(), str(tmp_path / "db.sqlite"))
    result = pipeline.ingest_batch(str(data))
    rows = sqlite3.connect(tmp_path / "db.sqlite").execute(
        "SELECT id, n, ok, at FROM events ORDER BY id"
    ).fetchall()
    return pipeline, result, rows


def test_ids_keep_leading_zeros_and_types_are_stored_natively(tmp_path):
    _, _, rows = load(tmp_path, "id,n,ok,at\n007,3,true,2026-01-02T03:04:05\n")
    assert rows == [("007", 3, 1, "2026-01-02T03:04:05")]


def test_invalid_int_bool_and_datetime_are_quarantined(tmp_path):
    _, (clean, bad, _), rows = load(
        tmp_path, "id,n,ok,at\na,2.5,true,\nb,1,maybe,\nc,1,no,tomorrow\nd,1,no,2026-01-02\n"
    )
    assert [r[0] for r in rows] == ["d"]
    assert len(bad) == 3


def test_duplicate_keys_in_one_batch_are_all_quarantined(tmp_path):
    _, (_, bad, summary), rows = load(tmp_path, "id,n,ok,at\n1,1,,\n1,2,,\n2,3,,\n")
    assert [r[0] for r in rows] == ["2"]
    assert summary.column_violations["duplicate_primary_key"] == 2


def test_rerunning_a_batch_changes_nothing(tmp_path):
    pipeline, _, rows = load(tmp_path, "id,n,ok,at\n1,1,,\n2,x,,\n")
    pipeline.ingest_batch(str(tmp_path / "batch.csv"))
    assert pipeline.count_clean_records() == 1
    assert pipeline.count_quarantine_records() == 1


def test_database_from_version_1_is_upgraded(tmp_path):
    db = sqlite3.connect(tmp_path / "db.sqlite")
    db.execute(
        "CREATE TABLE dataflow_quarantine (id INTEGER PRIMARY KEY AUTOINCREMENT, table_name TEXT NOT NULL,"
        " primary_key_val TEXT, reasons TEXT NOT NULL, raw_payload TEXT NOT NULL, quarantined_at TEXT NOT NULL)"
    )
    db.commit()
    db.close()
    pipeline, _, _ = load(tmp_path, "id,n,ok,at\n2,x,,\n")
    assert pipeline.count_quarantine_records() == 1


@pytest.mark.parametrize(
    "extra",
    [
        {"name": 'x"; DROP TABLE y; --'},
        {"name": "dataflow_quarantine"},
        {"primary_key": ["missing"]},
    ],
)
def test_unsafe_or_inconsistent_contracts_are_rejected(extra):
    with pytest.raises(ValueError):
        contract(**extra)


def test_cli_exits_2_when_the_quarantine_threshold_is_exceeded(tmp_path, monkeypatch):
    spec = tmp_path / "contract.json"
    contract(max_quarantine_rate=0.1).to_json(str(spec))
    (tmp_path / "batch.csv").write_text("id,n,ok,at\n1,x,,\n")
    monkeypatch.setattr(
        "sys.argv",
        ["dataflow-guard", "--contract", str(spec), "--data", str(tmp_path / "batch.csv"),
         "--db", str(tmp_path / "db.sqlite"), "--report", str(tmp_path / "r.md")],
    )
    with pytest.raises(SystemExit) as exit_info:
        main()
    assert exit_info.value.code == 2
