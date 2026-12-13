"""Explicit owner confirmation for conflicts with retained source evidence."""

from src.ingestion import ROOT, transaction
from src.publication import REDEMPTIONS, merge, reconcile_updates, record_acceptance


def resolve_owner(db, transaction_key, member_key, actor, reason, *, marker="?", fault=None):
    transaction_key, member_key, actor, reason = (
        value.strip() for value in (transaction_key, member_key, actor, reason)
    )
    if not all((transaction_key, member_key, actor, reason)):
        raise ValueError("Transaction key, member key, actor and reason are required")

    previous = db.execute(
        f"select member_key from ops.redemption_owner_resolutions where transaction_key = {marker}",
        [transaction_key],
    ).fetchone()
    if previous:
        if previous[0] != member_key:
            raise ValueError("This transaction already has a confirmed owner")
        return

    # Archived staging also covers ownership disputes published before occurrence auditing existed.
    owners, selected = db.execute(
        f"""
        select count(distinct s.member_key),
               count(case when s.member_key = {marker} then 1 end)
        from stg.stg_redemptions s join ops.ingestion_audit a on a.file_id = s.file_id
        where s.transaction_key = {marker} and s.is_valid
          and a.last_success in ('PUBLISHED', 'COMPLETED')
        """,
        [member_key, transaction_key],
    ).fetchone()
    if owners < 2 or not selected:
        raise ValueError("Owner confirmation requires a recorded dispute and an observed owner")

    columns = ", ".join(f"s.{column}" for column in (REDEMPTIONS.key, *REDEMPTIONS.columns))
    db.execute(
        (ROOT / "warehouse/resolve_ownership.sql").read_text().format(
            marker=marker, columns=columns
        ),
        [transaction_key, member_key],
    )
    current = db.execute(
        f"select member_key from gold.fact_redemption where transaction_key = {marker}",
        [transaction_key],
    ).fetchone()
    if (current and current[0] != member_key
            and not db.execute("select 1 from resolved_redemption_update").fetchone()):
        raise ValueError("Changing a published owner requires a valid event at or above its watermark")

    with transaction(db):
        merge(db, REDEMPTIONS, REDEMPTIONS.target, "select * from resolved_redemption_update")
        reconcile_updates(db, REDEMPTIONS, "resolved_redemption_update")
        record_acceptance(db, REDEMPTIONS, "resolved_redemption_update")
        db.execute(
            f"""
            update gold.fact_redemption set is_disputed = false, updated_at = current_timestamp
            from (
                select g.transaction_key
                from gold.fact_redemption g
                join stg.stg_redemptions s on s.transaction_key = g.transaction_key
                    and s.event_ts = g.event_ts and s.member_key = g.member_key and s.is_valid
                join ops.ingestion_audit a on a.file_id = s.file_id
                where g.transaction_key = {marker} and g.is_disputed
                    and a.last_success in ('PUBLISHED', 'COMPLETED')
                group by g.transaction_key having count(distinct s.record_hash) = 1
            ) clean where fact_redemption.transaction_key = clean.transaction_key
            """,
            [transaction_key],
        )
        if fault:
            fault()
        db.execute(
            f"""
            insert into ops.redemption_owner_resolutions
                (transaction_key, member_key, actor, reason)
            values ({marker}, {marker}, {marker}, {marker})
            """,
            [transaction_key, member_key, actor, reason],
        )
