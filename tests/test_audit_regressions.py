"""Synthetic-only probes of the unchanged SkyPoints checkout.

Run with the checkout's Python and PYTHONPATH pointing at the checkout.
Each assertion expresses the expected invariant and can fail on the audited code.
"""
import json
import shutil
import subprocess
import sys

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
    from src.ownership import resolve_owner

    with connect(db) as con:
        key, = con.execute("select distinct transaction_key from stg.stg_redemptions").fetchone()
        assert con.execute(
            "select member_key, conflict_type, resolution_status "
            "from ops.redemption_ownership_conflicts order by event_ts"
        ).fetchall() == [
            ("SKYPOINTS:R1", "OWNER_MISMATCH", "OPEN"),
            ("SKYPOINTS:R2", "OWNER_MISMATCH", "OPEN"),
        ]

        def fail():
            raise RuntimeError("rollback owner change")

        with pytest.raises(RuntimeError, match="rollback owner change"):
            resolve_owner(con, key, "SKYPOINTS:R1", "reviewer", "Partner confirmed", fault=fail)
        assert con.execute("select * from gold.fact_redemption").fetchall() == []
        assert con.execute("select * from ops.redemption_owner_resolutions").fetchall() == []
        resolve_owner(con, key, "SKYPOINTS:R1", "reviewer", "Partner confirmed")

    assert scalar(db, "select member_key from gold.fact_redemption") == "SKYPOINTS:R1"
    conflicting_dir = tmp_path / "duplicate-name"
    conflicting_dir.mkdir()
    same_time_wrong_owner = redemption_file(
        conflicting_dir, "20240117_000000", json.dumps(document("20240117", "R2"))
    )
    run(db, [specs[2], same_time_wrong_owner])
    run(db, [*specs, same_time_wrong_owner])
    with connect(db) as con:
        assert con.execute(
            "select member_key, file_id, is_disputed from gold.fact_redemption"
        ).fetchone() == ("SKYPOINTS:R1", specs[2].file_id, False)
        assert con.execute(
            "select actor, reason, resolved_at is not null from ops.redemption_owner_resolutions"
        ).fetchall() == [("reviewer", "Partner confirmed", True)]
        assert con.execute(
            "select member_key, resolution_status from ops.redemption_ownership_conflicts "
            "order by event_ts"
        ).fetchall() == [
            ("SKYPOINTS:R1", "CONFIRMED_OWNER"),
            ("SKYPOINTS:R2", "REJECTED_OWNER"),
            ("SKYPOINTS:R2", "REJECTED_OWNER"),
        ]
        with pytest.raises(ValueError, match="already has a confirmed owner"):
            resolve_owner(con, key, "SKYPOINTS:R2", "reviewer", "Do not overwrite")


@pytest.fixture(scope="module")
def published_fixture(tmp_path_factory):
    db = tmp_path_factory.mktemp("audit-integrity") / "original.duckdb"
    run(db, [FileSpec.from_path(path) for path in sorted((ROOT / "data/fixtures").glob("SKYPOINTS_*"))])
    dbt_command(db, "test")
    return db


@pytest.mark.parametrize("statements", [
    ("update gold.dim_member set age = 999 where member_key = 'SKYPOINTS:0001'",),
    (
        "update gold.dim_member set member_name = 'Drifted' where member_key = 'SKYPOINTS:0001'",
        "update gold.table_india set member_name = 'Drifted' where member_key = 'SKYPOINTS:0001'",
    ),
    ("update gold.fact_redemption set miles = 0, status = 'PENDING' where txn_id = 'SYN001'",),
    ("update gold.fact_redemption set event_ts = '2024-01-01' where txn_id = 'SYN001'",),
    ("update gold.fact_redemption set array_index = 999 where txn_id = 'SYN001'",),
    ("update gold.fact_redemption set partner = 'Wrong' where txn_id = 'SYN001'",),
])
def test_dbt_detects_gold_payload_drift_even_with_unchanged_hash(
    tmp_path, published_fixture, statements
):
    db = tmp_path / "test.duckdb"
    shutil.copyfile(published_fixture, db)
    with connect(db) as con:
        for statement in statements:
            con.execute(statement)
    with pytest.raises(subprocess.CalledProcessError) as failure:
        dbt_command(db, "test", "--select", "published_lineage_is_valid")
    assert failure.value.returncode == 1


@pytest.mark.parametrize("statements", [
    (
        "delete from gold.dim_member where member_key = 'SKYPOINTS:0001'",
        "delete from gold.table_india where member_key = 'SKYPOINTS:0001'",
        "delete from gold.fact_redemption where txn_id = 'SYN002'",
    ),
    (
        "insert into gold.fact_redemption select * replace ('unexpected' as transaction_key) "
        "from gold.fact_redemption where txn_id = 'SYN002'",
    ),
    (
        "update stg.stg_members set was_published = false",
        "delete from gold.dim_member",
    ),
])
def test_dbt_detects_missing_unexpected_or_unrecorded_publication(
    tmp_path, published_fixture, statements
):
    db = tmp_path / "test.duckdb"
    shutil.copyfile(published_fixture, db)
    with connect(db) as con:
        for statement in statements:
            con.execute(statement)
    with pytest.raises(subprocess.CalledProcessError) as failure:
        dbt_command(db, "test", "--select", "published_keys_match_acceptance")
    assert failure.value.returncode == 1


def test_dbt_detects_stale_but_internally_consistent_gold(tmp_path, published_fixture):
    db = tmp_path / "test.duckdb"
    shutil.copyfile(published_fixture, db)
    tables = ("dim_member", "table_india", "fact_redemption")
    with connect(db) as con:
        for table in tables:
            con.execute(f"create table previous_{table} as select * from gold.{table}")

    original = next((ROOT / "data/fixtures").glob("*.dat")).read_text().splitlines()
    member = member_file(tmp_path, "20240116_000000", "\n".join(original[:2]) + "\n")
    doc = json.loads(next((ROOT / "data/fixtures").glob("*.json")).read_text())
    doc["feed_date"] = "20240116"
    redemption = redemption_file(tmp_path, "20240116_000000", json.dumps(doc))
    run(db, [member, redemption])
    dbt_command(db, "test", "--select", "published_keys_match_acceptance")

    with connect(db) as con:
        for table in tables:
            con.execute(f"delete from gold.{table}")
            con.execute(f"insert into gold.{table} select * from previous_{table}")
    dbt_command(db, "test", "--select", "published_lineage_is_valid", "country_targets_reconcile")
    with pytest.raises(subprocess.CalledProcessError) as failure:
        dbt_command(db, "test", "--select", "published_keys_match_acceptance")
    assert failure.value.returncode == 1


def test_cli_resume_surfaces_unrecoverable_discovered_batch(tmp_path, monkeypatch):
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
