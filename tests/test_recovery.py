from pathlib import Path

import pytest

from src.adapters import FileSpec
from src.ingestion import connect
from src.pipeline import run

FIXTURE = next(Path("data/fixtures").glob("*.dat"))


@pytest.mark.parametrize(
    ("failure_point", "last_success", "member_count"),
    [("after_raw", "RAW_LOADED", 0), ("after_publication", "PUBLISHED", 6)],
)
def test_resume_durable_checkpoint(tmp_path, failure_point, last_success, member_count):
    warehouse = tmp_path / "test.duckdb"
    spec = FileSpec.from_path(FIXTURE)

    def fail(step):
        if failure_point == step:
            raise RuntimeError("injected")

    with pytest.raises(RuntimeError, match="injected"):
        run(warehouse, [spec], fault=fail)

    with connect(warehouse) as db:
        assert db.execute("select status, last_success from ops.ingestion_audit").fetchone() == (
            "FAILED", last_success,
        )
        assert db.execute("select count(*) from gold.dim_member").fetchone() == (member_count,)
        before_retry = db.execute("select * from gold.dim_member order by member_key").fetchall()

    # Resume from durable records even if the original input is temporarily unavailable.
    assert run(warehouse, []) == [("members", "COMPLETED", 1, 6)]
    with connect(warehouse) as db:
        assert db.execute("select count(*) from raw.members").fetchone() == (6,)
        assert db.execute("select count(*) from stg.stg_members").fetchone() == (6,)
        assert db.execute("select count(*) from gold.dim_member").fetchone() == (6,)
        if last_success == "PUBLISHED":
            assert db.execute(
                "select * from gold.dim_member order by member_key"
            ).fetchall() == before_retry


def test_same_content_distinct_dates_and_same_name_correction(tmp_path):
    warehouse = tmp_path / "test.duckdb"
    first = tmp_path / "SKYPOINTS_MEMBER_20240115_000000.dat"
    later = tmp_path / "SKYPOINTS_MEMBER_20240116_000000.dat"
    first.write_bytes(FIXTURE.read_bytes())
    later.write_bytes(FIXTURE.read_bytes())
    a, b = FileSpec.from_path(first), FileSpec.from_path(later)
    assert a.checksum == b.checksum
    assert a.file_id != b.file_id
    run(warehouse, [a, b])

    later.write_text(later.read_text().replace("|GLD||TN|IN|", "|SLV||TN|IN|"))
    changed = FileSpec.from_path(later)
    assert changed.file_id != b.file_id
    run(warehouse, [changed])
    with connect(warehouse) as db:
        assert db.execute("select count(*) from ops.ingestion_audit").fetchone() == (3,)
        assert db.execute(
            "select tier_code, is_disputed from gold.dim_member where member_key = 'SKYPOINTS:0001'"
        ).fetchone() == ("GLD", True)
        assert db.execute("select count(*) from ops.country_reconciliation").fetchone() == (0,)
