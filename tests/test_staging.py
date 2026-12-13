from datetime import date, timedelta

import pytest

from src.adapters import FileSpec
from src.ingestion import checkpoint, connect, ingest
from src.staging import stage_members

HEADER = (
    "|H|Member_Name|Member_Id|Enrollment_Date|Last_Flight_Date|Tier_Code|"
    "Agent_Name|State|Country|Post_Code|DOB|Is_Active"
)
BUSINESS_DATE = date(2023, 2, 28)

CASES = [
    ("Valid", "IN", "00101", "02292000", 89, 23, "N", []),
    ("Valid", "US", "", "03012000", 90, 22, "N", []),
    ("Valid", "AU", "", "02272000", 91, 23, "Y", []),
    ("Valid", "PHIL", "", "", None, None, None, []),
    (" \t", "CAN", "", "", None, None, None, ["MISSING_NAME"]),
    ("X" * 256, "USA", "", "", None, None, None, ["NAME_TOO_LONG"]),
    ("Valid", "USA", "12A", "", None, None, None, ["INVALID_POST_CODE"]),
    ("Valid", "ZZ", "", "02312000", None, None, None, ["INVALID_DOB"]),
    ("Valid", "", "", "022920000", None, None, None, ["INVALID_DOB"]),
    ("Valid", "", "", "", -1, None, "N", ["FUTURE_FLIGHT"]),
]


@pytest.fixture(scope="module")
def staged(tmp_path_factory):
    directory = tmp_path_factory.mktemp("member_staging")
    db_path = directory / "warehouse.duckdb"
    path = directory / "SKYPOINTS_MEMBER_20230228_000000.dat"
    rows = []
    for index, (name, country, post, dob, lag, *_expected) in enumerate(CASES):
        flight = (BUSINESS_DATE - timedelta(days=lag)).strftime("%Y%m%d") if lag is not None else ""
        rows.append(f"|D|{name}|{index:03}|20200101|{flight}|GLD|||{country}|{post}|{dob}|")
    path.write_text("\n".join((HEADER, *rows)) + "\n")
    with connect(db_path) as db:
        file_id = ingest(db, FileSpec.from_path(path))
    stage_members(db_path)
    stage_members(db_path)  # Same file after dbt succeeds but before audit advances.
    with connect(db_path) as db:
        checkpoint(db, file_id, "STAGED")
        return db.execute(
            """
            select member_id, age, stale_member, errors, warnings, is_valid, post_code
            from stg.stg_members order by member_id
            """
        ).fetchall()


@pytest.mark.parametrize("index,case", enumerate(CASES))
def test_validation_and_metrics(staged, index, case):
    _, country, post, _, _, age, stale, errors = case
    assert len(staged) == len(CASES)
    member_id, actual_age, actual_stale, actual_errors, warnings, valid, postcode = staged[index]
    assert (member_id, actual_age, actual_stale, actual_errors, valid) == (
        f"{index:03}", age, stale, errors, not errors,
    )
    assert postcode == (post or None)
    assert warnings == {"": ["MISSING_COUNTRY"], "ZZ": ["UNKNOWN_COUNTRY"]}.get(country, [])
