"""Snowflake deployment for a single designated publisher host."""

import argparse
import hashlib
import json
import os
import re
from contextlib import contextmanager
from dataclasses import dataclass
from itertools import batched
from pathlib import Path

from src.adapters import FIELDS, FileSpec, daily_file_metadata
from src.countries import bootstrap_countries
from src.ingestion import (
    ROOT,
    IncompleteDiscovery,
    abandon_discovery,
    require_discoveries_complete,
    transaction,
    writer_lock,
)
from src.ownership import resolve_owner
from src.publication import COUNTRY_COLUMNS, MEMBERS, REDEMPTIONS, publish_members, publish_redemptions
from src.signatures import rebuild_signatures
from src.staging import dbt_command

SQL = ROOT / "warehouse/snowflake"
STAGES = {"s3": "raw.s3_landing", "internal": "raw.assessment_stage"}
SAFE_PATH = re.compile(r"[A-Za-z0-9_./=+-]+")


@dataclass(frozen=True)
class ManifestFile:
    path: str
    staged_name: str
    file: FileSpec
    physical_records: int

    @classmethod
    def from_dict(cls, row, *, version_required):
        path, staged_name, sha = row["path"], row["staged_name"], row["sha256"]
        if not SAFE_PATH.fullmatch(path) or path.startswith("/") or ".." in Path(path).parts:
            raise ValueError("Invalid relative COPY path")
        if not re.fullmatch(r"[0-9a-f]{64}", sha):
            raise ValueError("Expected lowercase SHA-256")
        version = row.get("version")
        if version_required and not version:
            raise ValueError("S3 manifest requires an immutable object version")
        logical_name = Path(path).name.removesuffix(".gz")
        metadata = daily_file_metadata(logical_name)
        if not metadata:
            raise ValueError("Expected a standard daily feed filename")
        source, feed, event = metadata
        physical = row["physical_records"]
        if type(physical) is not int or physical < 1:
            raise ValueError("Expected a positive physical record count")
        return cls(path, staged_name, FileSpec(Path(logical_name), source, feed, event.date(), event, sha, version), physical)



class WarehouseSession:
    def __init__(self, cursor):
        self.cursor = cursor

    def execute(self, sql, params=None):
        if params is None:
            return self.cursor.execute(sql, num_statements=0)
        return self.cursor.execute(sql, params)


@contextmanager
def snowflake_session():
    import snowflake.connector

    options = {
        field: os.environ[f"SNOWFLAKE_{field.upper()}"]
        for field in ("account", "user", "role", "warehouse", "database")
    }
    authentication = os.getenv("SNOWFLAKE_AUTHENTICATOR", "externalbrowser")
    options["authenticator"] = authentication
    if authentication == "SNOWFLAKE_JWT":
        options["private_key_file"] = os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"]
    with snowflake.connector.connect(**options) as connection, connection.cursor() as cursor:
        warehouse = WarehouseSession(cursor)
        warehouse.execute(
            "alter session set timezone = 'UTC', timestamp_type_mapping = 'TIMESTAMP_NTZ', "
            "error_on_nondeterministic_merge = true"
        )
        yield warehouse


def bootstrap(db):
    for name in ("bootstrap", "members", "redemptions"):
        sql = (ROOT / f"warehouse/{name}.sql").read_text()
        sql = sql.replace("raw_payload json", "raw_payload variant")
        sql = sql.replace("timestamptz", "timestamp_ltz")
        db.execute(sql)
    bootstrap_countries(db, COUNTRY_COLUMNS, snowflake=True)
    db.execute((SQL / "stages.sql").read_text())


def copy_query(stage, files):
    paths = ", ".join(f"'{file.path}'" for file in files)
    return f"""
        copy into copy_buffer (staged_name, line_no, original_record)
        from (select metadata$filename, metadata$file_row_number, $1 from @{STAGES[stage]})
        files = ({paths})
        file_format = (format_name = 'RAW.TEXT_RECORDS')
        on_error = abort_statement force = true
    """


def member_raw_query():
    bindings = [
        f"'{field}', get(c.parts, array_position(to_variant('{field}'), c.headers) + 2)"
        for field in sorted(FIELDS | {"post_code"})
    ]
    return (SQL / "member_raw.sql").read_text().format(field_bindings=",\n           ".join(bindings))


def load_files(db, stage, manifest):
    if not manifest:
        raise ValueError("Manifest is empty")
    for get_key in (lambda item: item.path, lambda item: item.staged_name, lambda item: item.file.file_id):
        if len({get_key(item) for item in manifest}) != len(manifest):
            raise ValueError("Manifest contains duplicate paths, staged names or file identities")
    ids = sorted(item.file.file_id for item in manifest)
    batch_id = hashlib.sha256("".join(ids).encode()).hexdigest()
    db.execute(
        """
        create or replace temporary table load_manifest (
            file_id varchar, staged_name varchar, physical_records bigint
        );
        create or replace temporary table copy_buffer (
            staged_name varchar, line_no bigint, original_record varchar
        );
        """
    )
    for item in manifest:
        spec = item.file
        db.execute(
            """
            merge into ops.ingestion_audit t using (select %s as file_id) s on t.file_id = s.file_id
            when matched then update set attempts = t.attempts + 1
            when not matched then insert (
                file_id, source_system, feed, file_name, source_version, checksum, business_date,
                event_ts, batch_id, status, last_success, attempts
            ) values (s.file_id, %s, %s, %s, %s, %s, to_date(%s), to_timestamp_ntz(%s), %s,
                      'DISCOVERED', 'DISCOVERED', 1)
            """,
            [spec.file_id, spec.source, spec.feed, spec.path.name, spec.version, spec.checksum,
             spec.business_date.isoformat(), spec.event_ts.isoformat(), batch_id],
        )
        db.execute(
            "insert into load_manifest values (%s, %s, %s)",
            [spec.file_id, item.staged_name, item.physical_records],
        )
    pending = {row[0] for row in db.execute(
        "select a.file_id from ops.ingestion_audit a join load_manifest m using (file_id) "
        "where a.last_success = 'DISCOVERED'"
    ).fetchall()}
    if not pending:
        return
    try:
        for files in batched((item for item in manifest if item.file.file_id in pending), 1000):
            db.execute(copy_query(stage, files))
        mismatch = db.execute(
            """
            with copied as (
                select staged_name, count(*) as lines, count(distinct line_no) as distinct_lines
                from copy_buffer group by staged_name
            ), expected as (
                select m.staged_name, m.physical_records
                from load_manifest m join ops.ingestion_audit a using (file_id)
                where a.last_success = 'DISCOVERED'
            )
            select 1 from expected e full join copied c using (staged_name)
            where c.lines is distinct from e.physical_records or c.distinct_lines <> c.lines
            limit 1
            """
        ).fetchone()
        if mismatch:
            raise RuntimeError("COPY did not match the immutable manifest")
        commit_raw(db)
    except Exception as error:
        db.execute(
            "insert into ops.copy_failures (batch_id, query_id, error_class) values (%s, %s, %s)",
            [batch_id, getattr(error, "sfqid", None), type(error).__name__],
        )
        db.execute(
            """
            update ops.ingestion_audit
            set status = 'FAILED', error = %s, updated_at = current_timestamp
            where last_success = 'DISCOVERED' and file_id in (select file_id from load_manifest)
            """,
            [type(error).__name__],
        )
        raise


def commit_raw(db):
    with transaction(db):
        db.execute(member_raw_query())
        db.execute(
            """
            insert into raw.redemptions (
                file_id, source_row, source_system, file_name, checksum, business_date, event_ts,
                batch_id, raw_record, raw_payload, structural_error
            )
            select a.file_id, c.line_no, a.source_system, a.file_name, a.checksum, a.business_date,
                   a.event_ts, a.batch_id, coalesce(c.original_record, ''),
                   try_parse_json(c.original_record, 's'),
                   case when try_parse_json(c.original_record, 's') is null
                             and try_parse_json(c.original_record, 'd') is not null
                        then 'DUPLICATE_JSON_KEY' end
            from copy_buffer c join load_manifest m on c.staged_name = m.staged_name
            join ops.ingestion_audit a on m.file_id = a.file_id
            where a.last_success = 'DISCOVERED' and a.feed = 'redemptions'
            """
        )
        db.execute(
            """
            update ops.ingestion_audit
            set raw_count = counts.raw_count, status = 'RAW_LOADED', last_success = 'RAW_LOADED',
                error = null, updated_at = current_timestamp
            from (
                select m.file_id, count(s.file_id) as raw_count from load_manifest m
                left join (
                    select file_id from raw.members where file_id in (select file_id from load_manifest)
                    union all
                    select file_id from raw.redemptions where file_id in (select file_id from load_manifest)
                ) s on s.file_id = m.file_id
                group by m.file_id
            ) counts
            where ingestion_audit.file_id = counts.file_id and last_success = 'DISCOVERED'
            """
        )


def stage_and_publish(db):
    states = set(db.execute(
        "select distinct last_success from ops.ingestion_audit",
    ).fetchall())
    if ("RAW_LOADED",) in states:
        try:
            dbt_command(None, "build", "--exclude", "tag:full_reconciliation", target="snowflake")
        except Exception as error:
            stamp_failure(db, "RAW_LOADED", error)
            raise
        db.execute(
            """
            update ops.ingestion_audit set status = 'STAGED', last_success = 'STAGED',
                updated_at = current_timestamp, error = null where last_success = 'RAW_LOADED'
            """
        )
    for feed, publish in (("members", publish_members), ("redemptions", publish_redemptions)):
        if db.execute(
            "select 1 from ops.ingestion_audit where feed = %s and last_success = 'STAGED' limit 1",
            [feed],
        ).fetchone():
            try:
                publish(db)
            except Exception as error:
                stamp_failure(db, "STAGED", error, feed)
                raise
    db.execute(
        """
        update ops.ingestion_audit set status = 'COMPLETED', last_success = 'COMPLETED',
            updated_at = current_timestamp, error = null where last_success = 'PUBLISHED'
        """
    )


def stamp_failure(db, durable_state, error, feed=None):
    db.execute(
        """
        update ops.ingestion_audit set status = 'FAILED', error = %s,
            updated_at = current_timestamp
        where last_success = %s and (%s is null or feed = %s)
        """,
        [type(error).__name__, durable_state, feed, feed],
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command", choices=("bootstrap", "run", "abandon-file", "resolve-owner", "rebuild-ledger")
    )
    parser.add_argument("--stage", choices=STAGES, default="internal")
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--file-id")
    parser.add_argument("--reason")
    parser.add_argument("--transaction-key")
    parser.add_argument("--member-key")
    parser.add_argument("--actor")
    parser.add_argument("--feed", choices=("members", "redemptions"))
    args = parser.parse_args()
    lock_path = os.environ.get("SKYPOINTS_SNOWFLAKE_LOCK_PATH")
    if not lock_path:
        parser.error("Set SKYPOINTS_SNOWFLAKE_LOCK_PATH on the designated publisher host")
    manifest = [
        ManifestFile.from_dict(row, version_required=args.stage == "s3")
        for row in json.loads(args.manifest.read_text())
    ] if args.manifest else []
    with writer_lock(lock_path), snowflake_session() as db:
        if args.command == "bootstrap":
            bootstrap(db)
        elif args.command == "rebuild-ledger":
            if not args.feed:
                parser.error("rebuild-ledger requires --feed")
            rebuild_signatures(db, MEMBERS if args.feed == "members" else REDEMPTIONS)
        elif args.command == "abandon-file":
            if not args.file_id or not args.reason:
                parser.error("abandon-file requires --file-id and --reason")
            try:
                abandon_discovery(db, args.file_id, args.reason, marker="%s")
            except ValueError as error:
                parser.error(str(error))
        elif args.command == "resolve-owner":
            if not all((args.transaction_key, args.member_key, args.actor, args.reason)):
                parser.error("resolve-owner requires --transaction-key, --member-key, --actor and --reason")
            try:
                resolve_owner(
                    db, args.transaction_key, args.member_key, args.actor, args.reason, marker="%s"
                )
            except ValueError as error:
                parser.error(str(error))
        else:
            if manifest:
                load_files(db, args.stage, manifest)
            stage_and_publish(db)
            try:
                require_discoveries_complete(db)
            except IncompleteDiscovery as error:
                parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
