"""Reproducible, isolated assessment demonstration with synthetic fixtures."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

from src.adapters import FileSpec
from src.ingestion import ROOT, connect
from src.staging import dbt_command

FIXTURES = ROOT / "data/fixtures"


def demo(run):
    with TemporaryDirectory(prefix="skypoints-demo-") as directory:
        temp = Path(directory)
        warehouse = temp / "demo.duckdb"
        members = next(FIXTURES.glob("*.dat"))
        redemptions = next(FIXTURES.glob("*.json"))
        header, profile, *_ = members.read_text().splitlines()
        doc = json.loads(redemptions.read_text())
        completed = {**doc["redemptions"][1], "status": "COMPLETED"}
        unmatched = {**completed, "txn_id": "SYN003"}

        def member_file(day, *details):
            path = temp / f"SKYPOINTS_MEMBER_{day}_000000.dat"
            path.write_text("\n".join((header, *details)) + "\n")
            return path

        def redemption_file(day, time, member, transaction):
            path = temp / f"SKYPOINTS_REDEMPTION_{day}_{time}.json"
            path.write_text(json.dumps({
                "member_id": member, "feed_date": day, "redemptions": [transaction],
            }))
            return path

        orphan = redemption_file("20240115", "010000", "0007", unmatched)
        baseline = [FileSpec.from_path(path) for path in (members, redemptions, orphan)]
        run(warehouse, baseline)
        first = snapshot(warehouse)
        assert first["member_0001"] == ("IND", "2020-01-01")
        assert first["status_002"] == "PENDING"
        assert first["unresolved"] == 1

        move = member_file(
            "20240117", profile.replace("|IN|", "|US|").replace("|20200101|", "|20191231|"),
            "|D|Test Late Arrival|0007|20200101||SLV|||CAN|||A",
        )
        status = redemption_file("20240117", "000000", "0001", completed)
        update = [FileSpec.from_path(path) for path in (move, status)]
        run(warehouse, update)

        older = member_file("20240116", profile.replace("|IN|", "|AU|"))
        invalid = member_file("20240118", profile.replace("|20200101|", "|20201313|"))
        late = [FileSpec.from_path(path) for path in (older, invalid)]
        run(warehouse, late)
        final = snapshot(warehouse)
        assert final == {
            "members": 7, "redemptions": 3, "member_0001": ("USA", "2019-12-31"),
            "status_002": "COMPLETED", "unresolved": 0, "member_quarantine": 1,
            "newer_rejected": 1, "country_reconciliation_errors": 0,
            "country_counts": {"AUS": 1, "CAN": 2, "PHL": 1, "UNK": 1, "USA": 2},
        }
        run(warehouse, [*baseline, *update, *late])
        assert snapshot(warehouse) == final
        dbt_command(warehouse, "test")
        return {"initial": first, "final": final, "replay_stable": True}


def snapshot(warehouse):
    with connect(warehouse) as db:
        counts = db.execute(
            "select target_country, count(*) from gold.country_members group by 1 order by 1"
        ).fetchall()
        member = db.execute(
            "select country_code, cast(enrollment_date as varchar) from gold.dim_member "
            "where member_key = 'SKYPOINTS:0001'"
        ).fetchone()
        (status,) = db.execute(
            "select status from gold.fact_redemption where txn_id = 'SYN002'"
        ).fetchone()
        members, redemptions, unresolved, quarantined, rejected, errors = db.execute(
            """
            select (select count(*) from gold.dim_member),
                   (select count(*) from gold.fact_redemption),
                   (select count(*) from gold.redemption_with_current_member
                    where current_member_country is null),
                   (select count(*) from stg.quarantine_members),
                   (select count(*) from stg.newer_rejected_members),
                   (select count(*) from ops.country_reconciliation)
            """
        ).fetchone()
        return {
            "members": members, "redemptions": redemptions, "member_0001": member,
            "status_002": status, "unresolved": unresolved, "member_quarantine": quarantined,
            "newer_rejected": rejected, "country_reconciliation_errors": errors,
            "country_counts": dict(counts),
        }
