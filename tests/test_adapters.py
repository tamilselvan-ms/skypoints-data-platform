from datetime import datetime

import pytest
from openpyxl import Workbook

from src.adapters import LEGACY, FileSpec, records
from src.ingestion import connect, ingest, writer_lock

HEADER = (
    "|H|Member_Name|Member_Id|Enrollment_Date|Last_Flight_Date|Tier_Code|"
    "Agent_Name|State|Country|DOB|Is_Active"
)
DETAIL = "|D|Synthetic|0001|20200101||GLD|||IN||A"


def test_flat_layout_and_rejects(tmp_path):
    path = tmp_path / "SKYPOINTS_MEMBER_20240115_000000.dat"
    path.write_text(f"{HEADER}\n{DETAIL}\n|D|broken\n")
    valid, invalid = list(records(FileSpec.from_path(path)))
    assert valid.payload["member_id"] == "0001"
    assert valid.source_row == 2
    assert invalid.error == "DETAIL_FIELD_COUNT"
    assert invalid.original == "|D|broken"


@pytest.mark.parametrize("country", ["AUS", "IND", "USA"])
def test_legacy_layout(tmp_path, country):
    path = tmp_path / f"{country}.xlsx"
    book = Workbook()
    sheet = book.active
    sheet.append(list(LEGACY[country]))
    enrollment = {
        "AUS": "2021-13-13",
        "IND": datetime(2021, 1, 1),
        "USA": 1012021,
    }[country]
    row = {
        "member_id": 1, "member_name": "Synthetic", "enrollment_date": enrollment,
        "dob": "NULL", "member_type": "Individual",
    }
    sheet.append([row.get(field) for field in LEGACY[country].values()])
    book.save(path)
    event = datetime(2024, 1, 15)
    spec = FileSpec.from_path(path, event)
    with connect(tmp_path / "test.duckdb") as db:
        first = ingest(db, spec)
        assert ingest(db, spec) == first
        assert db.execute("select count(*) from raw.members").fetchone() == (1,)
        assert db.execute("select source_system from raw.members").fetchone() == (
            f"LEGACY_{country}",
        )
    record, = records(spec)
    assert record.payload["enrollment_date"] == {
        "AUS": "INVALID:2021-13-13", "IND": "20210101", "USA": "20210101",
    }[country]
    assert record.payload.get("dob") is None


def test_legacy_workbook_rejects_formula_error_and_boolean_id(tmp_path):
    path = tmp_path / "IND.xlsx"
    book = Workbook()
    sheet = book.active
    sheet.append(list(LEGACY["IND"]))
    for identifier, name in [("=1+1", "Synthetic"), (2, "#REF!"), (True, "Synthetic"),
                             ("0004", "Valid")]:
        sheet.append([identifier, name, None, "GLD", datetime(2021, 1, 1), None, None])
    book.save(path)

    formula, error, boolean, valid = records(FileSpec.from_path(path, datetime(2024, 1, 1)))
    assert [(r.source_row, r.error, r.payload) for r in (formula, error, boolean)] == [
        (2, "INVALID_EXCEL_CELL_MEMBER_ID", None),
        (3, "INVALID_EXCEL_CELL_MEMBER_NAME", None),
        (4, "INVALID_EXCEL_CELL_MEMBER_ID", None),
    ]
    assert "=1+1" in formula.original and "#REF!" in error.original
    assert valid.payload["member_id"] == "0004"


def test_writer_lock(tmp_path):
    path = tmp_path / "test.duckdb"
    with writer_lock(path), pytest.raises(BlockingIOError), writer_lock(path):
        pytest.fail("concurrent writer acquired lock")


def test_changed_file_cannot_publish_under_stale_checksum(tmp_path):
    path = tmp_path / "SKYPOINTS_MEMBER_20240115_000000.dat"
    path.write_text(f"{HEADER}\n{DETAIL}\n")
    spec = FileSpec.from_path(path)
    path.write_text(f"{HEADER}\n{DETAIL.replace('Synthetic', 'Replaced')}\n")
    with connect(tmp_path / "test.duckdb") as db:
        with pytest.raises(ValueError, match="checksum"):
            ingest(db, spec)
        assert db.execute("select count(*) from raw.members").fetchone() == (0,)
        assert db.execute("select status, last_success from ops.ingestion_audit").fetchone() == (
            "FAILED", "DISCOVERED",
        )


def test_invalid_utf8_is_structurally_rejected(tmp_path):
    path = tmp_path / "SKYPOINTS_MEMBER_20240115_000000.dat"
    path.write_bytes(HEADER.encode() + b"\n" + DETAIL.encode().replace(b"Synthetic", b"Invalid\xff"))
    record, = records(FileSpec.from_path(path))
    assert record.error == "INVALID_UTF8"
    assert r"Invalid\udcff" in record.original


@pytest.mark.parametrize("raw", [
    '{"member_id":"R1","member_id":"R2","redemptions":[]}',
    '{"member_id":"R1","redemptions":[{"txn_id":"T1","txn_id":"T2"}]}',
    '{"member_id":"R1","redemptions":[{"txn_id":"T1","t\\u0078n_id":"T2"}]}',
])
def test_duplicate_json_keys_are_retained(raw, tmp_path):
    path = tmp_path / "SKYPOINTS_REDEMPTION_20240115_000000.json"
    path.write_text(raw)
    record, = records(FileSpec.from_path(path))
    assert (record.source_row, record.original, record.error) == (1, raw, "DUPLICATE_JSON_KEY")


def test_local_warehouse_and_lock_are_private(tmp_path):
    import stat

    path = tmp_path / "audit.duckdb"
    lock = path.with_suffix(".duckdb.lock")
    with writer_lock(path), connect(path):
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        assert stat.S_IMODE(lock.stat().st_mode) == 0o600
    path.chmod(0o644)
    lock.chmod(0o644)
    with writer_lock(path), connect(path):
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        assert stat.S_IMODE(lock.stat().st_mode) == 0o600
