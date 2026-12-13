import json
from pathlib import Path

FIXTURES = Path("data/fixtures")


def test_synthetic_member_contract():
    header, *rows = next(FIXTURES.glob("*.dat")).read_text().splitlines()
    fields = header.split("|")[2:]
    assert len(fields) == 11
    records = [dict(zip(fields, row.split("|")[2:], strict=True)) for row in rows]
    assert {row["Country"] for row in records} == {"IN", "US", "AU", "CAN", "PHIL", "ZZ"}
    assert records[0]["Member_Id"] == "0001"
    assert records[0]["Post_Code"] == "00123"


def test_synthetic_redemption_contract():
    doc = json.loads(next(FIXTURES.glob("*.json")).read_text())
    assert doc["feed_date"] == "20240115"
    assert {txn["status"] for txn in doc["redemptions"]} == {"PENDING", "COMPLETED"}
