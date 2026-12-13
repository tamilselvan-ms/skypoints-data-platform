"""Profile one hot-key update in a disposable copy of a synthetic fixture warehouse."""

import argparse
import json
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from src.ingestion import connect
from src.publication import MEMBERS, prepare

PROFILE = """
explain analyze select s.* from stg.stg_members s
join affected_keys k on k.member_key = s.member_key
join ops.ingestion_audit a on a.file_id = s.file_id
where s.is_valid and a.last_success in ('STAGED', 'PUBLISHED', 'COMPLETED')
"""

LEDGER_PROFILE = """
explain analyze select h.entity_key, h.event_ts, h.record_hash, h.owner_key
from ops.event_signatures h
join pending_times p on p.entity_key = h.entity_key and p.event_ts = h.event_ts
where h.feed = 'members'
"""


def print_scans(node):
    if "operator_rows_scanned" in node and "SCAN" in node.get("operator_name", ""):
        table = node.get("extra_info", {}).get("Table", "<temporary>")
        print(
            f"scan {table}: {node['operator_rows_scanned']} rows scanned, "
            f"{node['operator_cardinality']} rows returned"
        )
    for child in node.get("children", ()):
        print_scans(child)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path, help="Completed synthetic fixture database")
    parser.add_argument("--in-range", action="store_true", help="Replay an existing hot timestamp")
    options = parser.parse_args()
    with TemporaryDirectory(prefix="skypoints-history-") as temp:
        test_db = Path(temp) / "history.duckdb"
        shutil.copyfile(options.database, test_db)
        with connect(test_db) as db:
            db.execute("""
                insert into stg.stg_members
                select s.* replace (
                    100 + i as source_row,
                    event_ts + i * interval '1 second' as event_ts)
                from stg.stg_members s cross join range(100000) t(i)
                where s.member_key = 'SKYPOINTS:0001'
            """)
            db.execute("""
                insert into ops.ingestion_audit (
                    file_id, source_system, feed, file_name, checksum, business_date, event_ts,
                    batch_id, status, last_success, attempts, raw_count
                )
                select 'audit-pending', source_system, feed, file_name, checksum, business_date,
                      event_ts, batch_id, 'STAGED', 'STAGED', 1, 1
                from ops.ingestion_audit where feed = 'members'
            """)
            lag = "50000 seconds" if options.in_range else "7 days"
            db.execute(f"""
                insert into stg.stg_members
                select * replace ('audit-pending' as file_id, event_ts + interval '{lag}' as event_ts)
                from stg.stg_members where member_key = 'SKYPOINTS:0001' and source_row = 2
            """)
            ledger = db.execute(
                "select 1 from information_schema.tables "
                "where table_schema = 'ops' and table_name = 'event_signatures'"
            ).fetchone()
            if ledger:
                from src.signatures import rebuild_signatures

                start = perf_counter()
                rebuild_signatures(db, MEMBERS)
                print(f"one-time ledger rebuild seconds: {perf_counter() - start:.6f}")

            start = perf_counter()
            prepare(db, MEMBERS)
            print(f"steady-state prepare seconds: {perf_counter() - start:.6f}")
            relations = ["stg.stg_members", "affected_keys", "accepted_updates"]
            relations += (
                ["pending_events", "historical_signatures", "ops.event_signatures"]
                if ledger else ["eligible_history"]
            )
            for table in relations:
                print(table, db.execute(f"select count(*) from {table}").fetchone()[0])
            query = LEDGER_PROFILE if ledger else PROFILE
            plan = db.execute(query.replace("explain analyze", "explain (analyze, format json)"))
            print_scans(json.loads(plan.fetchone()[1]))
            print(db.execute(query).fetchone()[1])


if __name__ == "__main__":
    main()
