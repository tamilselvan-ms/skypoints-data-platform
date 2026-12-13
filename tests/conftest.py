"""Business vectors reused by the local and credential-gated warehouse suites."""

import json

import pytest

from src.ingestion import ROOT


class BusinessVectors:
    def __init__(self, directory):
        self.directory = directory
        sample = next((ROOT / "data/fixtures").glob("*.dat"))
        self.header = sample.read_text().splitlines()[0]

    def members(self, date, country, *, invalid_enrollment=False):
        path = self.directory / f"SKYPOINTS_MEMBER_{date}_000000.dat"
        path.write_text(
            f"{self.header}\n"
            f"|D|Vector Leap|V001|20200101|20221130|GLD||TN|{country}|01234|02292000|A\n"
            f"|D|Vector Missing|V002|{'20211313' if invalid_enrollment else '20200101'}|"
            "|SLV|||XX|||\n"
        )
        return path

    def redemptions(self, date, status, miles, *, malformed=False):
        path = self.directory / f"SKYPOINTS_REDEMPTION_{date}_000000.json"
        item = {
            "txn_id": "VECTOR1", "txn_date": "20230225", "partner": "VectorAir",
            "miles_redeemed": miles, "status": status,
        }
        doc = {"member_id": "V001", "feed_date": date, "redemptions": [item]}
        documents = [json.dumps(doc)]
        if malformed:
            fractional = {"member_id": "V001", "feed_date": date, "redemptions": [
                {**item, "txn_id": "BAD_MILES", "miles_redeemed": 1.25},
            ]}
            documents.append(json.dumps(fractional))
            documents.append(json.dumps(doc).replace(
                '"txn_id": "VECTOR1"', '"txn_id": "VECTOR1", "txn_id": "OTHER"'
            ))
        path.write_text("\n".join(documents) + "\n")
        return path

    @property
    def initial(self):
        return (
            self.members("20230228", "IN"),
            self.redemptions("20230228", "PENDING", 9223372036854775807),
        )

    @property
    def update(self):
        return (
            self.members("20230301", "US", invalid_enrollment=True),
            self.redemptions("20230301", "COMPLETED", 5, malformed=True),
        )

    @property
    def late(self):
        return (
            self.members("20230227", "AU"),
            self.redemptions("20230227", "PENDING", 3),
        )

    @staticmethod
    def verify(db, *, updated):
        assert db.execute(
            """
            select member_id, country_code, post_code, age, stale_member
            from gold.dim_member where member_id in ('V001', 'V002') order by member_id
            """
        ).fetchall() == [
            ("V001", "USA" if updated else "IND", "01234", 23, "Y" if updated else "N"),
            ("V002", "UNK", None, None, None),
        ]
        assert db.execute(
            """
            select current_member_country, status, miles
            from gold.redemption_with_current_member where txn_id = 'VECTOR1'
            """
        ).fetchone() == (
            ("USA", "COMPLETED", 5) if updated else ("IND", "PENDING", 9223372036854775807)
        )
        if updated:
            assert db.execute(
                "select count(*) from stg.quarantine_members where member_id = 'V002'"
            ).fetchone() == (1,)
            assert db.execute(
                "select count(*) from stg.quarantine_redemptions where txn_id = 'BAD_MILES'"
            ).fetchone() == (1,)
            assert db.execute(
                "select count(*) from stg.quarantine_redemption_documents where raw_record like '%VECTOR1%'"
            ).fetchone() == (1,)
        assert db.execute("select count(*) from ops.country_reconciliation").fetchone() == (0,)


@pytest.fixture
def business_vectors(tmp_path):
    return BusinessVectors(tmp_path)
