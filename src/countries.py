"""Physical country tables and exact reconciliation against canonical members."""

from src.ingestion import ROOT

COUNTRIES = {
    "IND": "table_india",
    "USA": "table_usa",
    "AUS": "table_australia",
    "CAN": "table_canada",
    "PHL": "table_philippines",
    "UNK": "table_unknown",
}


def reconciliation(columns, affected=False):
    return (ROOT / "warehouse/reconcile_countries.sql").read_text().format(
        columns=", ".join(columns),
        scope="where member_key in (select member_key from affected_keys)" if affected else "",
        mismatches=" or ".join(
            f"d.{column} is distinct from t.{column}" for column in columns if column != "member_key"
        ),
    )


def bootstrap_countries(db, columns, *, snowflake=False):
    for table in COUNTRIES.values():
        layout = "like gold.dim_member" if snowflake else "as select * from gold.dim_member where false"
        db.execute(f"create table if not exists gold.{table} {layout}")
    union = " union all ".join(
        f"select {', '.join(columns)}, '{code}' as target_country from gold.{table}"
        for code, table in COUNTRIES.items()
    )
    db.execute(f"create view if not exists gold.country_members as {union}")
    query = reconciliation(columns)
    db.execute(f"create view if not exists ops.country_reconciliation as {query}")


def prepare_moves(db):
    db.execute(
        """
        create or replace temporary table moving_members as
        select d.member_key, d.country_code as previous_country
        from gold.dim_member d join accepted_updates s using (member_key)
        where d.country_code <> s.country_code
        """
    )


def delete_previous_countries(db):
    for code, table in COUNTRIES.items():
        db.execute(
            f"""
            delete from gold.{table} using moving_members m
            where {table}.member_key = m.member_key and m.previous_country = '{code}'
            """
        )


def publish_countries(db, columns):
    assignments = ", ".join(f"{name} = s.{name}" for name in columns if name != "member_key")
    fields = ", ".join(columns)
    values = ", ".join(f"s.{name}" for name in columns)
    for code, table in COUNTRIES.items():
        db.execute(
            f"""
            merge into gold.{table} t using (
                select {fields} from gold.dim_member
                where country_code = '{code}' and member_key in
                   (select member_key from accepted_updates union
                    select member_key from batch_conflicts)
            ) s on t.member_key = s.member_key
            when matched then update set {assignments}
            when not matched then insert ({fields}) values ({values})
            """
        )
    if db.execute(reconciliation(columns, affected=True) + " limit 1").fetchone():
        raise RuntimeError("Country target reconciliation failed")
