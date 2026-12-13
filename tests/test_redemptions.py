import json
from pathlib import Path

import pytest

from src.adapters import FileSpec
from src.ingestion import checkpoint, connect, ingest
from src.pipeline import run
from src.publication import publish_redemptions
from src.staging import dbt_command

FIXTURES = Path("data/fixtures")


def redemption(tmp_path, day, documents):
    file = tmp_path / f"SKYPOINTS_REDEMPTION_{day}_000000.json"
    file.write_text("\n".join(
        doc if isinstance(doc, str) else json.dumps(doc) for doc in documents
    ))
    return FileSpec.from_path(file)


def document(member, day, *transactions):
    return {"member_id": member, "feed_date": day, "redemptions": list(transactions)}


def txn(key="SYN002", **changes):
    return {
        "txn_id": key, "txn_date": "20240113", "partner": "SyntheticAir",
        "miles_redeemed": 5000, "status": "COMPLETED", **changes,
    }


def test_empty_deliveries_are_rejected_and_empty_array_is_valid(tmp_path):
    path = tmp_path / "test.duckdb"
    empty = redemption(tmp_path, "20240115", [""])
    whitespace = redemption(tmp_path, "20240116", [" \n\t"])
    valid = redemption(tmp_path, "20240117", [document("0001", "20240117")])
    run(path, [empty, whitespace, valid])
    run(path, [empty, whitespace, valid])
    with connect(path) as db:
        assert db.execute("""
            select status, last_success, error, raw_count, valid_documents, rejected_documents
            from ops.ingestion_audit join ops.file_metrics using (file_id) order by business_date
        """).fetchall() == [
            ("REJECTED", "COMPLETED", "EMPTY_REDEMPTION_FILE", 1, 0, 1),
            ("REJECTED", "COMPLETED", "EMPTY_REDEMPTION_FILE", 1, 0, 1),
            ("COMPLETED", "COMPLETED", None, 1, 1, 0),
        ]
        assert db.execute("select count(*) from gold.fact_redemption").fetchone() == (0,)


@pytest.mark.parametrize(("corruption", "message"), [
    ("update stg.stg_redemption_documents set source_row = 2", "RAW-to-STG occurrences"),
    ("update stg.stg_redemptions set array_index = 0", "redemption array occurrences"),
    ("update stg.stg_redemptions set array_index = array_index + 1",
     "redemption array occurrences"),
])
def test_pending_redemption_occurrence_coverage(tmp_path, corruption, message):
    path = tmp_path / "test.duckdb"
    spec = FileSpec.from_path(next(FIXTURES.glob("*.json")))
    with connect(path) as db:
        ingest(db, spec)
    dbt_command(path, "build", "--exclude", "tag:full_reconciliation")
    with connect(path) as db:
        checkpoint(db, spec.file_id, "STAGED")
        db.execute(corruption)
        with pytest.raises(RuntimeError, match=message):
            publish_redemptions(db)
        assert db.execute("select count(*) from gold.fact_redemption").fetchone() == (0,)
        assert db.execute("select last_success from ops.ingestion_audit").fetchone() == ("STAGED",)


def test_redemption_validation_order_and_late_member(tmp_path):
    db_path = tmp_path / "test.duckdb"
    sample = FileSpec.from_path(next(FIXTURES.glob("*.json")))
    run(db_path, [sample])
    with connect(db_path) as db:
        assert db.execute(
            "select txn_id, status, current_member_country "
            "from gold.redemption_with_current_member order by txn_id"
        ).fetchall() == [("SYN001", "COMPLETED", None), ("SYN002", "PENDING", None)]

    day = "20240116"
    field_errors = [
        txn("fraction", miles_redeemed=0.1),
        txn("negative", miles_redeemed=-1),
        txn("string", miles_redeemed="5"),
        txn("boolean", miles_redeemed=True),
        txn("oversized", miles_redeemed=9223372036854775808),
        txn("future", txn_date="20240117"),
    ]
    update = redemption(tmp_path, day, [
        document("0001", day, txn(), txn(), *field_errors),
        document("0001", day),
        '{"member_id":',
        {**document("0001", day), "redemptions": {}},
    ])
    member = FileSpec.from_path(next(FIXTURES.glob("*.dat")))
    run(db_path, [update, member])
    older = redemption(tmp_path, "20240114", [
        document("0001", "20240114", txn(status="PENDING")),
    ])
    run(db_path, [older, sample, update])
    with connect(db_path) as db:
        assert db.execute(
            "select txn_id, status, current_member_country, current_member_tier "
            "from gold.redemption_with_current_member order by txn_id"
        ).fetchall() == [
            ("SYN001", "COMPLETED", "IND", "GLD"), ("SYN002", "COMPLETED", "IND", "GLD"),
        ]
        assert db.execute(
            """
            select source_occurrences, valid_documents, rejected_documents, valid_events,
                   rejected_events, accepted_events, duplicate_events
            from ops.file_metrics where file_id = ?
            """,
            [update.file_id],
        ).fetchone() == (4, 2, 2, 2, 6, 1, 1)
        assert db.execute("select count(*) from stg.quarantine_redemption_documents").fetchone() == (
            2,
        )
        assert db.execute(
            "select errors, count(*) from stg.quarantine_redemptions group by errors order by 2"
        ).fetchall() == [(["TXN_AFTER_FEED"], 1), (["INVALID_MILES"], 5)]


def test_pretty_object_and_conflicting_ownership(tmp_path):
    db_path = tmp_path / "test.duckdb"
    pretty = redemption(tmp_path, "20240115", [
        json.dumps(document("0001", "20240115", txn()), indent=2),
    ])
    reassignment = redemption(tmp_path, "20240116", [
        document("0002", "20240116", txn()),
    ])
    run(db_path, [pretty])
    run(db_path, [reassignment])
    with connect(db_path) as db:
        assert db.execute("select member_key from gold.fact_redemption").fetchone() == (
            "SKYPOINTS:0001",
        )
        assert db.execute("select count(*) from ops.event_conflicts").fetchone() == (1,)
