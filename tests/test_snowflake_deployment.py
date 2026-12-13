import os
import hmac
import json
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
def test_snowflake_copy_dbt_and_transaction(tmp_path, business_vectors):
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
        assert db.execute(
            "select count(*) from ops.cloud_copy_files "
            "where copy_result = 'COPIED' and actual_staged_name is not null"
        ).fetchone() == (3,)

        vector_initial = [upload(db, file) for file in business_vectors.initial]
        load_files(db, "internal", vector_initial)
        stage_and_publish(db)
        business_vectors.verify(db, updated=False)
        vector_update = [upload(db, file) for file in business_vectors.update]
        load_files(db, "internal", vector_update)
        stage_and_publish(db)
        vector_late = [upload(db, file) for file in business_vectors.late]
        load_files(db, "internal", vector_late + vector_initial + vector_update)
        stage_and_publish(db)
        business_vectors.verify(db, updated=True)
        dbt_command(None, "test", target="snowflake")


def signed_example(*, path=None, version="version-1", swap_names=False):
    from src.cloud_manifest import IMMUTABILITY_CONTRACT

    key = bytes(range(32))
    file = example(path or f"members/sha256={'a' * 64}/SKYPOINTS_MEMBER_20240115_000000.dat.gz")
    file["version"] = version
    file["staged_name"] = "landing/" + file["path"]
    manifest = {
        "schema_version": 1, "producer": "fixture-producer",
        "stage_url": "s3://fixture-bucket/landing/",
        "immutability": IMMUTABILITY_CONTRACT,
        "files": [file],
    }
    if swap_names:
        other = file | {"path": file["path"].replace("20240115", "20240116")}
        file["staged_name"] = "landing/" + other["path"]
        other["staged_name"] = "landing/" + file["path"]
        manifest["files"].append(other)
    canonical = json.dumps(manifest, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    signature = hmac.digest(key, canonical.encode(), "sha256").hex()
    payload = json.dumps({"manifest": manifest, "hmac_sha256": signature})
    options = {"key": key, "prefix": manifest["stage_url"], "producer": manifest["producer"]}
    return payload, options


def test_s3_manifest_authentication_and_stage_binding():
    from src.cloud_manifest import verify_s3_manifest, verify_stage_location

    payload, options = signed_example()
    manifest = verify_s3_manifest(payload, **options)
    assert manifest.files[0].file.version == "version-1"
    assert manifest.prefix == options["prefix"]

    class Stage:
        def __init__(self, prefix):
            self.prefix = prefix

        def execute(self, sql):
            assert sql == "describe stage raw.s3_landing"
            return self

        def fetchall(self):
            return [("STAGE_LOCATION", "URL", "String", f'["{self.prefix}"]', "")]

    verify_stage_location(Stage(options["prefix"]), manifest)
    with pytest.raises(ValueError, match="stage URL"):
        verify_stage_location(Stage("s3://different/landing/"), manifest)
    with pytest.raises(ValueError, match="authentication failed"):
        verify_s3_manifest(payload.replace("version-1", "version-2"), **options)
    with pytest.raises(ValueError, match="provenance contract"):
        verify_s3_manifest(payload, **(options | {"producer": "different"}))
    with pytest.raises(ValueError, match="authenticated"):
        load_files(None, "s3", [manifest.files[0]])


def test_authenticated_equal_count_objects_cannot_swap_staged_names():
    from src.cloud_manifest import verify_s3_manifest

    payload, options = signed_example(swap_names=True)
    with pytest.raises(ValueError, match="same bucket object"):
        verify_s3_manifest(payload, **options)


def test_internal_staged_name_matches_exact_relative_path():
    row = example()
    with pytest.raises(ValueError, match="relative COPY path"):
        ManifestFile.from_dict(row, version_required=False)
    row["staged_name"] = row["path"]
    assert ManifestFile.from_dict(row, version_required=False).staged_name == row["path"]


@pytest.mark.parametrize(
    ("path", "version", "message"),
    [
        ("members/SKYPOINTS_MEMBER_20240115_000000.dat.gz", "v1", "content-addressed"),
        (None, "null", "immutable object version"),
    ],
)
def test_authenticated_invalid_s3_manifest_fails_closed(path, version, message):
    from src.cloud_manifest import verify_s3_manifest

    payload, options = signed_example(path=path, version=version)
    with pytest.raises(ValueError, match=message):
        verify_s3_manifest(payload, **options)


def test_manifest_copy_audit_keeps_identity_and_actual_counts(tmp_path):
    from src.ingestion import connect
    from src.snowflake_deploy import (
        SQL,
        associate_copy_query,
        record_copy_results,
        register_manifest_file,
        snapshot_copy_counts,
    )

    item = ManifestFile.from_dict(example(), version_required=True)
    original_path = "s3://fixture-bucket/landing/" + item.path
    with connect(tmp_path / "provenance.duckdb") as local:
        class Session:
            def execute(self, sql, params=None):
                sql = sql.replace("%s", "?")
                return local.execute(sql) if params is None else local.execute(sql, params)

        db = Session()
        definitions = (SQL / "stages.sql").read_text().split(
            "create table if not exists ops.cloud_manifest_files", 1
        )[1]
        db.execute(
            "create table if not exists ops.cloud_manifest_files"
            + definitions.replace("timestamp_ltz", "timestamptz").replace("timestamp_ntz", "timestamp")
        )
        db.execute("""
            create macro to_date(x) as cast(x as date);
            create macro to_timestamp_ntz(x) as cast(x as timestamp);
            create temporary table load_manifest (
                file_id varchar, staged_name varchar, physical_records bigint,
                object_path varchar, object_version varchar, copy_query_id varchar, copy_failed boolean
            );
            create temporary table copy_buffer (staged_name varchar, line_no bigint);
        """)
        register_manifest_file(db, "s3", item, original_path, None)
        associate_copy_query(db, [item], "copy-id")
        db.execute("insert into copy_buffer select ?, i from range(7) t(i)", [item.staged_name])
        snapshot_copy_counts(db)
        record_copy_results(db, "batch")
        record_copy_results(db, "batch")
        assert db.execute(
            "select object_path, object_version, source_system, feed, checksum, "
            "expected_physical_records from ops.cloud_manifest_files"
        ).fetchone() == (original_path, item.file.version, "SKYPOINTS", "members", "a" * 64, 7)
        assert db.execute(
            "select copy_query_id, actual_staged_name, copied_records, copy_result "
            "from ops.cloud_copy_files"
        ).fetchall() == [("copy-id", item.staged_name, 7, "COPIED")]
        associate_copy_query(db, [item], "failure-id", failed=True)
        db.execute("delete from copy_buffer")
        snapshot_copy_counts(db)
        record_copy_results(db, "batch")
        assert db.execute(
            "select copy_result, copied_records from ops.cloud_copy_files where copy_query_id = 'failure-id'"
        ).fetchone() == ("COPY_ERROR", 0)
