"""Local single-writer orchestration and durable RAW checkpoints."""

import fcntl
import json
import os
from contextlib import contextmanager
from itertools import batched
from pathlib import Path

from src.adapters import file_checksum, records

ROOT = Path(__file__).resolve().parents[1]


class IncompleteDiscovery(RuntimeError):
    pass


def require_discoveries_complete(db):
    pending = db.execute(
        "select file_id from ops.ingestion_audit where last_success = 'DISCOVERED' "
        "order by file_id limit 10"
    ).fetchall()
    if pending:
        file_ids = ", ".join(file_id for (file_id,) in pending)
        raise IncompleteDiscovery(
            "Files still await RAW ingestion. Resubmit the original inputs or abandon each "
            f"superseded discovery explicitly. Pending file IDs (up to 10): {file_ids}"
        )


def abandon_discovery(db, file_id, reason, *, marker="?"):
    if not reason.strip():
        raise ValueError("Abandonment requires a reason")
    with transaction(db):
        current = db.execute(
            f"select last_success from ops.ingestion_audit where file_id = {marker}", [file_id]
        ).fetchone()
        if current != ("DISCOVERED",):
            raise ValueError("Only an existing discovery that has not reached RAW can be abandoned")
        db.execute(
            f"update ops.ingestion_audit set status = 'ABANDONED', last_success = 'ABANDONED', "
            f"error = {marker}, updated_at = current_timestamp where file_id = {marker}",
            [reason.strip(), file_id],
        )


@contextmanager
def private_file_creation():
    # The assessment CLI owns one writer process. dbt inherits this umask.
    previous = os.umask(0o077)
    try:
        yield
    finally:
        os.umask(previous)


@contextmanager
def writer_lock(path):
    resolved = Path(path).resolve()
    with private_file_creation():
        resolved.parent.mkdir(parents=True, exist_ok=True)
        lock_path = resolved.with_suffix(resolved.suffix + ".lock")
        fd = os.open(lock_path, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "a") as lock:
            os.fchmod(lock.fileno(), 0o600)
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield


def connect(path):
    import duckdb

    from src.countries import bootstrap_countries
    from src.publication import COUNTRY_COLUMNS

    file = Path(path).resolve()
    if str(path) != ":memory:":
        for candidate in (file, file.with_suffix(file.suffix + ".wal")):
            try:
                fd = os.open(candidate, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            except FileNotFoundError:
                continue
            with os.fdopen(fd, "rb") as stream:
                os.fchmod(stream.fileno(), 0o600)
    with private_file_creation():
        db = duckdb.connect(str(path), config={"threads": "2"})
    try:
        for script in ("bootstrap.sql", "members.sql", "redemptions.sql"):
            db.execute((ROOT / "warehouse" / script).read_text())
        bootstrap_countries(db, COUNTRY_COLUMNS)
    except BaseException:
        db.close()
        raise
    return db


@contextmanager
def transaction(db):
    db.execute("begin")
    try:
        yield
        db.execute("commit")
    except BaseException:
        db.execute("rollback")
        raise


def checkpoint(db, file_id, status, raw_count=None):
    db.execute(
        """
        update ops.ingestion_audit
        set status = ?, last_success = ?, error = null, updated_at = current_timestamp,
            raw_count = coalesce(?, raw_count)
        where file_id = ?
        """,
        [status, status, raw_count, file_id],
    )


def mark_failed(db, file_id, error):
    # Error messages can include raw values from warehouse conversion failures.
    db.execute(
        """
        update ops.ingestion_audit set status = 'FAILED', error = ?,
            updated_at = current_timestamp where file_id = ?
        """,
        [type(error).__name__, file_id],
    )


def ingest(db, spec, batch_id=None):
    file_id = spec.file_id
    metadata = (
        spec.source, spec.path.name, spec.checksum, spec.business_date,
        spec.event_ts, batch_id or file_id,
    )
    db.execute(
        """
        insert into ops.ingestion_audit (
            file_id, source_system, file_name, checksum, business_date, event_ts, batch_id,
            source_version, feed, status, last_success, attempts
        )
        values (?, ?, ?, ?, ?, ?, ?, ?, ?, 'DISCOVERED', 'DISCOVERED', 1)
        on conflict (file_id) do update set attempts = ingestion_audit.attempts + 1
        """,
        [file_id, *metadata, spec.version, spec.feed],
    )
    state, registered_batch = db.execute(
        "select last_success, batch_id from ops.ingestion_audit where file_id = ?", [file_id],
    ).fetchone()
    if state != "DISCOVERED":
        return file_id

    table = {"members": "raw.members", "redemptions": "raw.redemptions"}[spec.feed]
    count = 0
    try:
        with transaction(db):
            for chunk in batched(records(spec), 1000):
                db.executemany(
                    f"""
                    insert into {table} (
                        file_id, source_row, source_system, file_name, checksum, business_date,
                        event_ts, batch_id, raw_record, raw_payload, structural_error
                    ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (file_id, record.source_row, *metadata[:-1], registered_batch,
                         record.original,
                         json.dumps(record.payload, default=str) if record.payload is not None
                         else None, record.error)
                        for record in chunk
                    ],
                )
                count += len(chunk)
            if file_checksum(spec.path) != spec.checksum:
                raise ValueError("Input checksum changed during ingestion")
            if spec.feed == "redemptions":
                db.execute(
                    "update raw.redemptions set raw_payload = try_cast(raw_record as json) "
                    "where file_id = ? and structural_error is null", [file_id],
                )
            checkpoint(db, file_id, "RAW_LOADED", count)
    except Exception as error:
        mark_failed(db, file_id, error)
        raise
    return file_id
