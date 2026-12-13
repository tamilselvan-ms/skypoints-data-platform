import os
from pathlib import Path

import pytest

from src.adapters import file_checksum
from src.publication import publish_members
from src.snowflake_deploy import (
    ManifestFile,
    bootstrap,
    copy_query,
    load_files,
    member_raw_query,
    snowflake_session,
    stage_and_publish,
)
from src.staging import dbt_command


def example(path="members/SKYPOINTS_MEMBER_20240115_000000.dat.gz"):
    return {
        "path": path, "staged_name": "stage-path/" + path,
        "sha256": "a" * 64, "version": "synthetic-version", "physical_records": 7,
    }


def test_copy_manifest_uses_safe_paths_and_abort():
    item = ManifestFile.from_dict(example(), version_required=True)
    sql = copy_query("s3", [item])
    assert "from @raw.s3_landing" in sql
    assert "on_error = abort_statement" in sql
    assert "METADATA$FILE_ROW_NUMBER".lower() in sql
    assert item.file.path.name.endswith(".dat")
    assert item.file.version == "synthetic-version"
    assert "array_position(to_variant('post_code')" in member_raw_query()


@pytest.mark.parametrize("path", ["../file", "file';DROP TABLE x", "/absolute", "name.xlsx"])
def test_copy_manifest_rejects_invalid_paths(path):
    with pytest.raises(ValueError):
        ManifestFile.from_dict(example(path), version_required=True)


def test_external_stage_requires_version():
    row = example()
    del row["version"]
    with pytest.raises(ValueError, match="version"):
        ManifestFile.from_dict(row, version_required=True)


@pytest.mark.skipif(os.getenv("SKYPOINTS_SNOWFLAKE_INTEGRATION") != "1",
                    reason="requires approved disposable Snowflake database and warehouse")
def test_snowflake_copy_dbt_and_transaction(tmp_path):
    database = os.environ["SNOWFLAKE_DATABASE"]
    if not database.upper().startswith("SKYPOINTS_CI_"):
        pytest.fail("Use a fresh disposable SKYPOINTS_CI_* database")
    files = list(Path("data/fixtures").glob("SKYPOINTS_*"))
    first_member = next(file for file in files if file.suffix == ".dat")
    update = tmp_path / "SKYPOINTS_MEMBER_20240116_000000.dat"
    header, first, *_rest = first_member.read_text().splitlines()
    update.write_text(header + "\n" + first.replace("|IN|", "|US|") + "\n")

    def upload(db, file):
        db.execute(
            f"put '{file.resolve().as_uri()}' @raw.assessment_stage "
            "auto_compress = false overwrite = false"
        )
        (staged_name,) = db.execute(
            f"select distinct metadata$filename from @raw.assessment_stage/{file.name}"
        ).fetchone()
        return ManifestFile.from_dict({
            "path": file.name, "staged_name": staged_name, "sha256": file_checksum(file),
            "physical_records": len(file.read_text().splitlines()),
        }, version_required=False)

    with snowflake_session() as db:
        bootstrap(db)
        assert db.execute("select count(*) from ops.ingestion_audit").fetchone() == (0,)
        initial = [upload(db, file) for file in files]
        load_files(db, "internal", initial)
        stage_and_publish(db)
        load_files(db, "internal", initial)
        assert db.execute("select count(*) from gold.fact_redemption").fetchone() == (2,)
        load_files(db, "internal", [upload(db, update)])
        dbt_command(None, "build", "--exclude", "tag:full_reconciliation", target="snowflake")
        db.execute("update ops.ingestion_audit set last_success = 'STAGED' where last_success = 'RAW_LOADED'")

        def fail(step):
            if step == "after_country_delete":
                raise RuntimeError("injected Snowflake rollback")

        with pytest.raises(RuntimeError, match="injected Snowflake rollback"):
            publish_members(db, fault=fail)
        assert db.execute("select count(*) from gold.table_india").fetchone() == (1,)
        stage_and_publish(db)
        assert db.execute("select count(*) from gold.table_india").fetchone() == (0,)
        assert db.execute("select count(*) from gold.table_usa").fetchone() == (2,)
        assert db.execute("select count(*) from ops.country_reconciliation").fetchone() == (0,)
        dbt_command(None, "test", target="snowflake")
