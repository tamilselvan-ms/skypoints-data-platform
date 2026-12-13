import json
import hashlib
from pathlib import Path
from types import SimpleNamespace

import duckdb
from jinja2 import Environment

FIXTURES = Path("data/fixtures")


def test_canonical_hash_uses_native_digest_and_fixed_date_format():
    macros = Environment().from_string(Path("dbt/macros/dialect.sql").read_text())
    snowflake = macros.make_module({"target": SimpleNamespace(type="snowflake")})
    sql = snowflake.canonical_hash(["birthday", "code"], dates=["birthday"])
    assert sql.startswith("sha2(concat(")
    assert "to_char(birthday, 'YYYY-MM-DD')" in sql
    assert sql.endswith(", 256)")

    local = macros.make_module({"target": SimpleNamespace(type="duckdb")})
    sql = local.canonical_hash(["birthday", "code"], dates=["birthday"])
    expected = hashlib.sha256("10:0001-02-032:é1".encode()).hexdigest()
    with duckdb.connect() as db:
        assert db.execute(
            f"select {sql} from (select date '0001-02-03' as birthday, 'é1' as code)"
        ).fetchone() == (expected,)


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


def test_country_seed_routing_matches_physical_country_tables(tmp_path):
    import csv

    from src.countries import COUNTRIES
    from src.ingestion import ROOT, connect

    with (ROOT / "dbt/seeds/country_map.csv").open() as seed:
        rows = list(csv.DictReader(seed))
    assert len({row["alias"] for row in rows}) == len(rows)
    assert {row["country_code"] for row in rows} == set(COUNTRIES)
    assert all(COUNTRIES[row["country_code"]] == row["target_table"] for row in rows)
    with connect(tmp_path / "routing.duckdb") as db:
        tables = {
            table for (table,) in db.execute(
                "select table_name from information_schema.tables "
                "where table_schema = 'gold' and table_type = 'BASE TABLE' and table_name like 'table_%'"
            ).fetchall()
        }
    assert tables == set(COUNTRIES.values())
