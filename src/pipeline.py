"""Local assessment workflow with resumable, durable file checkpoints."""

import argparse
import json
import os
from datetime import datetime
from pathlib import Path

from src.adapters import FileSpec
from src.ingestion import (
    IncompleteDiscovery,
    abandon_discovery,
    checkpoint,
    connect,
    ingest,
    mark_failed,
    require_discoveries_complete,
    transaction,
    writer_lock,
)
from src.ownership import resolve_owner
from src.publication import MEMBERS, REDEMPTIONS, publish_members, publish_redemptions
from src.signatures import rebuild_signatures
from src.staging import dbt_command

PUBLISHERS = {"members": publish_members, "redemptions": publish_redemptions}


def run(path, specs, *, fault=None, require_complete=False):
    with writer_lock(path):
        with connect(path) as db:
            for spec in specs:
                ingest(db, spec)
            staging = db.execute(
                "select file_id from ops.ingestion_audit where last_success = 'RAW_LOADED'"
            ).fetchall()
        if staging:
            try:
                if fault:
                    fault("after_raw")
                dbt_command(path, "build", "--exclude", "tag:full_reconciliation")
            except Exception as error:
                with connect(path) as db:
                    for (file_id,) in staging:
                        mark_failed(db, file_id, error)
                raise
            with connect(path) as db, transaction(db):
                for (file_id,) in staging:
                    checkpoint(db, file_id, "STAGED")
        with connect(path) as db:
            for feed, publish in PUBLISHERS.items():
                pending = db.execute(
                    "select file_id from ops.ingestion_audit where last_success = 'STAGED' and feed = ?",
                    [feed],
                ).fetchall()
                if pending:
                    try:
                        if feed == "members":
                            publish(db, fault=fault)
                        else:
                            publish(db)
                        if fault:
                            fault("after_publication")
                    except Exception as error:
                        for (file_id,) in pending:
                            mark_failed(db, file_id, error)
                        raise
            db.execute(
                """
                update ops.ingestion_audit
                set status = case when empty_delivery.reason is not null
                                  then 'REJECTED' else 'COMPLETED' end,
                    last_success = 'COMPLETED', error = empty_delivery.reason,
                    updated_at = current_timestamp
                from (
                    select a.file_id, coalesce(m.structural_error, r.structural_error) as reason
                    from ops.ingestion_audit a
                    left join raw.members m on m.file_id = a.file_id and m.source_row = 1
                        and m.structural_error = 'EMPTY_MEMBER_FILE'
                    left join raw.redemptions r on r.file_id = a.file_id and r.source_row = 1
                        and r.structural_error = 'EMPTY_REDEMPTION_FILE'
                    where a.last_success = 'PUBLISHED'
                ) empty_delivery
                where ingestion_audit.file_id = empty_delivery.file_id
                """
            )
            if require_complete:
                require_discoveries_complete(db)
            return db.execute(
                "select feed, status, count(*), sum(raw_count) from ops.ingestion_audit "
                "group by feed, status order by feed, status"
            ).fetchall()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path(os.getenv("SKYPOINTS_DB", "skypoints.duckdb")))
    subcommands = parser.add_subparsers(dest="command", required=True)
    subcommands.add_parser("bootstrap")
    subcommands.add_parser("demo")
    rebuild = subcommands.add_parser("rebuild-ledger", help="Rebuild signatures from archived staging")
    rebuild.add_argument("--feed", choices=PUBLISHERS, required=True)
    abandon = subcommands.add_parser("abandon-file", help="Retire an incomplete RAW discovery")
    abandon.add_argument("--file-id", required=True)
    abandon.add_argument("--reason", required=True)
    resolution = subcommands.add_parser("resolve-owner", help="Confirm a disputed redemption owner")
    resolution.add_argument("--transaction-key", required=True)
    resolution.add_argument("--member-key", required=True)
    resolution.add_argument("--actor", required=True)
    resolution.add_argument("--reason", required=True)
    run_parser = subcommands.add_parser("run")
    run_parser.add_argument("--input-dir", type=Path, required=True)
    run_parser.add_argument(
        "--legacy-event", "--business-date", type=datetime.fromisoformat,
        help="UTC event timestamp for legacy workbooks, or date for midnight UTC",
    )
    args = parser.parse_args()
    if args.command == "bootstrap":
        with writer_lock(args.db), connect(args.db):
            print("DuckDB schemas and tables ready")
    elif args.command == "demo":
        from src.demo import demo

        print(json.dumps(demo(run), sort_keys=True))
    elif args.command == "rebuild-ledger":
        with writer_lock(args.db), connect(args.db) as db:
            rebuild_signatures(db, MEMBERS if args.feed == "members" else REDEMPTIONS)
    elif args.command == "abandon-file":
        try:
            with writer_lock(args.db), connect(args.db) as db:
                abandon_discovery(db, args.file_id, args.reason)
        except ValueError as error:
            parser.error(str(error))
    elif args.command == "resolve-owner":
        try:
            with writer_lock(args.db), connect(args.db) as db:
                resolve_owner(db, args.transaction_key, args.member_key, args.actor, args.reason)
        except ValueError as error:
            parser.error(str(error))
    else:
        if not args.input_dir.is_dir():
            parser.error("input directory does not exist")
        files = sorted(p for p in args.input_dir.iterdir() if p.is_file() and not p.name.startswith("."))
        try:
            specs = [FileSpec.from_path(file, args.legacy_event) for file in files]
        except ValueError as error:
            parser.error(str(error))
        try:
            summary = run(args.db, specs, require_complete=True)
        except IncompleteDiscovery as error:
            parser.exit(1, f"{error}\n")
        for feed, status, files, rows in summary:
            print(f"{feed}: {status} files={files} raw_records={rows}")


if __name__ == "__main__":
    main()
