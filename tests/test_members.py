import pytest

from src.ingestion import checkpoint, connect
from src.publication import MEMBERS, publish_members
from src.signatures import rebuild_signatures

STAGE = """
create table stg.stg_members as
select *, true as is_valid, false as was_published from gold.dim_member where false
"""


@pytest.fixture
def db(tmp_path):
    with connect(tmp_path / "test.duckdb") as connection:
        connection.execute(STAGE)
        yield connection


def event(db, file_id, day, country="IND", payload="hash", valid=True, name="Synthetic"):
    db.execute(
        """
        insert into ops.ingestion_audit (
            file_id, source_system, feed, file_name, checksum, business_date, event_ts,
            batch_id, status, last_success, attempts, raw_count
        )
        values (?, 'SKYPOINTS', 'members', ?, 'hash', ?, ?, 'batch', 'STAGED', 'STAGED', 1, 1)
        """,
        [file_id, file_id, day, day],
    )
    db.execute("""
        insert into raw.members (
            file_id, source_row, source_system, file_name, checksum, business_date,
            event_ts, batch_id, raw_record
        )
        values (?, 2, 'SKYPOINTS', ?, 'hash', ?, ?, 'batch', 'Synthetic')
    """, [file_id, file_id, day, day])
    db.execute(
        """
        insert into stg.stg_members (
            member_key, member_id, member_name, enrollment_date, country_code, as_of_date,
            event_ts, file_id, source_row, record_hash, is_disputed, created_at, updated_at,
            is_valid
        ) values ('SKYPOINTS:1', '1', ?, '2020-01-01', ?, ?, ?, ?, 2, ?, false,
                  current_timestamp, current_timestamp, ?)
        """,
        [name, country, day, day, file_id, payload, valid],
    )


def state(db):
    return db.execute(
        "select file_id, country_code, is_disputed from gold.dim_member"
    ).fetchone()


def test_watermark_order_and_invalid_newer_event(db):
    event(db, "initial", "2024-01-01")
    publish_members(db)
    event(db, "unchanged", "2024-01-10")
    publish_members(db)
    event(db, "late", "2024-01-05", "USA", "new")
    event(db, "invalid", "2024-01-11", "USA", "bad", False)
    publish_members(db)
    assert state(db) == ("unchanged", "IND", False)


def test_conflict_after_publication(db):
    event(db, "initial", "2024-01-01")
    publish_members(db)
    checkpoint(db, "initial", "COMPLETED")
    event(db, "conflict", "2024-01-01", "USA", "other")
    publish_members(db)
    assert state(db) == ("initial", "IND", True)
    assert db.execute("select feed, entity_key from ops.event_conflicts").fetchall() == [
        ("members", "SKYPOINTS:1"),
    ]
    event(db, "correction", "2024-01-02", "USA", "other")
    publish_members(db)
    assert state(db) == ("correction", "USA", False)


def test_conflict_in_batch_and_identical_duplicate(db):
    event(db, "older", "2024-01-01")
    event(db, "older_duplicate", "2024-01-01")
    event(db, "conflict_a", "2024-02-01", "USA", "other")
    event(db, "conflict_b", "2024-02-01", "AUS", "different")
    publish_members(db)
    assert state(db) == ("older", "IND", False)


def test_atomic_migration_and_retry(db):
    event(db, "initial", "2024-01-01")
    publish_members(db)
    event(db, "intermediate", "2024-01-02", "AUS", "intermediate")
    event(db, "move", "2024-01-03", "USA", "move", name="Moved")

    def fail(step):
        if step == "after_country_delete":
            assert db.execute("select count(*) from gold.table_india").fetchone() == (0,)
            raise RuntimeError("injected rollback")

    with pytest.raises(RuntimeError, match="injected rollback"):
        publish_members(db, fault=fail)
    assert state(db) == ("initial", "IND", False)
    assert db.execute("select member_name from gold.table_india").fetchall() == [("Synthetic",)]
    assert db.execute("select last_success from ops.ingestion_audit where file_id = 'move'").fetchone() == (
        "STAGED",
    )
    assert db.execute("select count(*) from ops.event_signatures").fetchone() == (1,)
    assert db.execute(
        "select file_id from stg.stg_members where was_published"
    ).fetchall() == [("initial",)]

    publish_members(db)
    assert state(db) == ("move", "USA", False)
    assert db.execute("select * from gold.table_india").fetchall() == []
    assert db.execute("select * from gold.table_australia").fetchall() == []
    assert db.execute("select * from gold.table_usa").fetchall() == db.execute(
        "select * from gold.dim_member"
    ).fetchall()


def test_unknown_country_target_and_exactly_one_copy(db):
    event(db, "unknown", "2024-01-01", "UNK")
    publish_members(db)
    assert db.execute("select country_code from gold.table_unknown").fetchall() == [("UNK",)]
    assert db.execute("select * from ops.country_reconciliation").fetchall() == []


def test_metrics_reconcile_and_classify_each_file(db):
    event(db, "winner", "2024-01-10", "USA", "new")
    event(db, "older_in_batch", "2024-01-02")
    event(db, "identical", "2024-01-02")
    event(db, "rejected", "2024-01-11", "USA", "bad", False)
    publish_members(db)
    event(db, "late", "2024-01-03")
    publish_members(db)
    assert db.execute(
        """
        select file_id, accepted_events, duplicate_events, older_events, superseded_events,
               rejected_events from ops.file_metrics order by file_id
        """
    ).fetchall() == [
        ("identical", 0, 0, 0, 1, 0),
        ("late", 0, 0, 1, 0, 0),
        ("older_in_batch", 0, 1, 0, 0, 0),
        ("rejected", 0, 0, 0, 0, 1),
        ("winner", 1, 0, 0, 0, 0),
    ]


def test_incomplete_staging_blocks_publication(db):
    event(db, "incomplete", "2024-01-10")
    db.execute("update ops.ingestion_audit set raw_count = 2")
    with pytest.raises(RuntimeError, match="counts do not reconcile"):
        publish_members(db)
    assert state(db) is None
    assert db.execute("select last_success from ops.ingestion_audit").fetchone() == ("STAGED",)


def test_balanced_member_count_cannot_hide_missing_and_duplicate_occurrences(db):
    event(db, "incomplete", "2024-01-10")
    db.execute("insert into raw.members select * replace (3 as source_row) from raw.members")
    db.execute("insert into stg.stg_members select * from stg.stg_members")
    db.execute("update ops.ingestion_audit set raw_count = 2")
    with pytest.raises(RuntimeError, match="RAW-to-STG occurrences"):
        publish_members(db)
    assert state(db) is None
    assert db.execute("select last_success from ops.ingestion_audit").fetchone() == ("STAGED",)


def test_duplicate_against_multiple_historical_occurrences(db):
    event(db, "original", "2024-01-01")
    event(db, "initial_duplicate", "2024-01-01")
    publish_members(db)
    event(db, "another_file", "2024-01-01")
    publish_members(db)
    assert db.execute(
        "select source_occurrences, duplicate_events from ops.file_metrics "
        "where file_id = 'another_file'"
    ).fetchone() == (1, 1)


def test_rebuild_preserves_conflicts_and_excludes_pending_signatures(db):
    event(db, "accepted", "2024-01-01")
    publish_members(db)
    event(db, "contender", "2024-01-01", country="USA", payload="other")
    rebuild_signatures(db, MEMBERS)
    assert db.execute("select record_hash from ops.event_signatures").fetchall() == [("hash",)]
    publish_members(db)
    assert state(db) == ("accepted", "IND", True)
    assert db.execute("select count(*) from ops.event_signatures").fetchone() == (2,)


def test_file_metrics_distinguish_inserts_updates_watermarks_and_migrations(db):
    event(db, "insert", "2024-01-01")
    publish_members(db)
    event(db, "watermark", "2024-01-02")
    publish_members(db)
    event(db, "business", "2024-01-03", payload="changed", name="Changed")
    publish_members(db)
    event(db, "migration", "2024-01-04", country="USA", payload="moved")
    publish_members(db)
    assert db.execute(
        "select file_id, inserted_events, business_updates, watermark_only_updates, country_migrations "
        "from ops.file_metrics order by file_id"
    ).fetchall() == [
        ("business", 0, 1, 0, 0),
        ("insert", 1, 0, 0, 0),
        ("migration", 0, 1, 0, 1),
        ("watermark", 0, 0, 1, 0),
    ]
