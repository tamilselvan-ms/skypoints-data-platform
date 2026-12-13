"""Synthetic-only probes of the unchanged SkyPoints checkout.

Run with the checkout's Python and PYTHONPATH pointing at the checkout.
Each assertion expresses the expected invariant and can fail on the audited code.
"""
import json

import pytest

from src.adapters import FileSpec
from src.ingestion import ROOT, connect
from src.pipeline import run
from src.staging import dbt_command


def member_file(directory, stamp, text):
    path = directory / f"SKYPOINTS_MEMBER_{stamp}.dat"
    path.write_text(text)
    return FileSpec.from_path(path)


def redemption_file(directory, stamp, text):
    path = directory / f"SKYPOINTS_REDEMPTION_{stamp}.json"
    path.write_text(text)
    return FileSpec.from_path(path)


def scalar(db, sql):
    with connect(db) as con:
        return con.execute(sql).fetchone()[0]


def document(day, member="R1", **extra):
    return {
        "feed_date": day,
        "member_id": member,
        "redemptions": [
            dict(txn_id="T1", txn_date="20240101", partner="P1",
                 miles_redeemed=7, status="COMPLETED", **extra)
        ],
    }


def test_empty_member_file_requires_header(tmp_path):
    db = tmp_path / "test.duckdb"
    run(db, [member_file(tmp_path, "20240115_000000", "")])
    assert scalar(db, "select status from ops.ingestion_audit") == "REJECTED"
    assert scalar(db, "select structural_error from stg.quarantine_members") == "EMPTY_MEMBER_FILE"


def test_valid_member_header_without_details_is_complete(tmp_path):
    source = next((ROOT / "data/fixtures").glob("*.dat"))
    header = source.read_text().splitlines()[0]
    db = tmp_path / "test.duckdb"
    run(db, [member_file(tmp_path, "20240115_000000", header + "\n")])
    assert scalar(db, "select status from ops.ingestion_audit") == "COMPLETED"
    assert scalar(db, "select count(*) from raw.members") == 0


def test_duplicate_json_member_key_is_quarantined(tmp_path):
    db = tmp_path / "test.duckdb"
    raw = json.dumps(document("20240115")).replace(
        '"member_id": "R1"', '"member_id": "R1", "member_id": "R2"'
    )
    run(db, [redemption_file(tmp_path, "20240115_000000", raw)])
    assert scalar(db, "select count(*) from gold.fact_redemption") == 0


def test_pretty_object_with_leading_whitespace(tmp_path):
    db = tmp_path / "test.duckdb"
    run(db, [redemption_file(
        tmp_path, "20240115_000000", "\n" + json.dumps(document("20240115"), indent=2)
    )])
    assert scalar(db, "select count(*) from gold.fact_redemption") == 1


def test_legacy_dates_are_calendar_dates_and_respect_source_format(tmp_path):
    from openpyxl import Workbook
    book = Workbook()
    sheet = book.active
    sheet.append(["ID", "Name", "TierCode", "EnrollmentDate", "FlightDate"])
    sheet.append([1, "Wrong-format synthetic", "GLD", "20200101", None])
    sheet.append([2, "Year zero synthetic", "GLD", "00000101", None])
    file = tmp_path / "USA.xlsx"
    book.save(file)
    from datetime import datetime
    db = tmp_path / "test.duckdb"
    run(db, [FileSpec.from_path(file, datetime(2024, 1, 15))])
    with connect(db) as con:
        actual = con.execute("select member_id, cast(enrollment_date as varchar) "
                             "from gold.dim_member order by member_id").fetchall()
    assert actual == []


def test_owner_resolution_has_bounded_recovery(tmp_path):
    db = tmp_path / "test.duckdb"
    specs = [redemption_file(tmp_path, day + "_000000", json.dumps(document(day, owner)))
             for day, owner in (("20240115", "R1"), ("20240116", "R2"), ("20240117", "R1"))]
    run(db, specs[:2])
    assert scalar(db, "select count(*) from gold.fact_redemption") == 0
    run(db, specs[2:])
    with connect(db) as con:
        facts = con.execute("select member_key from gold.fact_redemption").fetchall()
        conflicts = con.execute("select count(*) from ops.event_conflicts").fetchone()[0]
    # Authoritative resolution is an open design decision. Today's implementation
    # has no way to express it, and the fresh occurrence is marked conflict too.
    assert (facts, conflicts) == ([], 2)


def test_dbt_detects_gold_payload_drift_even_with_unchanged_hash(tmp_path):
    db = tmp_path / "test.duckdb"
    run(db, [FileSpec.from_path(path) for path in sorted((ROOT / "data/fixtures").glob("SKYPOINTS_*"))])
    with connect(db) as con:
        for table in ("gold.dim_member", "gold.table_india"):
            con.execute(f"update {table} set member_name = 'Drifted name' where member_key = 'SKYPOINTS:0001'")
        con.execute("update gold.fact_redemption set miles = 0 where txn_id = 'SYN001'")
    import subprocess
    with pytest.raises(subprocess.CalledProcessError):
        dbt_command(db, "test")


def test_cli_resume_surfaces_unrecoverable_discovered_batch(tmp_path, monkeypatch):
    import subprocess
    import sys
    from src import ingestion

    source = tmp_path / "source"
    source.mkdir()
    db = tmp_path / "test.duckdb"
    spec = member_file(source, "20240115_000000", "synthetic")

    def unreadable(_):
        raise OSError("synthetic reader failure")

    monkeypatch.setattr(ingestion, "records", unreadable)
    with pytest.raises(OSError, match="synthetic"):
        run(db, [spec])
    spec.path.unlink()
    assert scalar(db, "select last_success from ops.ingestion_audit") == "DISCOVERED"
    command = [sys.executable, "-m", "src.pipeline", "--db", str(db)]
    result = subprocess.run(
        [*command, "run", "--input-dir", str(source)],
        capture_output=True, text=True,
    )
    assert result.returncode != 0, result.stdout
    assert spec.file_id in result.stderr
    subprocess.run(
        [*command, "abandon-file", "--file-id", spec.file_id, "--reason", "Source withdrawn"],
        check=True,
    )
    result = subprocess.run(
        [*command, "run", "--input-dir", str(source)], capture_output=True, text=True, check=True,
    )
    assert "ABANDONED" in result.stdout
    assert scalar(db, "select error from ops.ingestion_audit") == "Source withdrawn"
