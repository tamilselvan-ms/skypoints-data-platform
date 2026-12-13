"""Set-based event publication. The caller holds the exclusive writer lock."""

from dataclasses import dataclass

from src.countries import delete_previous_countries, prepare_moves, publish_countries
from src.ingestion import ROOT, transaction
from src.metrics import persist_metrics, prepare_metrics
from src.signatures import ensure_signatures, persist_signatures


@dataclass(frozen=True)
class Entity:
    feed: str
    staging: str
    target: str
    key: str
    columns: tuple[str, ...]
    tie_break: str = ""
    identity: str | None = None

    @property
    def stored_columns(self):
        return (self.key, *self.columns, "is_disputed")


MEMBERS = Entity(
    "members", "stg.stg_members", "gold.dim_member", "member_key",
    (
        "member_id", "member_name", "enrollment_date", "last_flight_date", "tier_code",
        "agent_name", "state", "country_raw", "country_code", "post_code", "dob", "is_active",
        "member_type", "age", "stale_member", "as_of_date", "event_ts", "file_id", "source_row",
        "record_hash",
    ),
)

REDEMPTIONS = Entity(
    "redemptions", "stg.stg_redemptions", "gold.fact_redemption", "transaction_key",
    ("member_key", "txn_id", "partner", "txn_date", "feed_date", "miles", "status",
     "event_ts", "file_id", "source_row", "array_index", "record_hash"),
    tie_break=", s.array_index", identity="member_key",
)
COUNTRY_COLUMNS = (*MEMBERS.stored_columns, 'created_at', 'updated_at')


def prepare(db, entity):
    ensure_signatures(db, entity)
    selected = ", ".join(f"s.{name}" for name in (entity.key, *entity.columns))
    ownership_sql = ""
    ownership_join = ""
    signature_owner_filter = ""
    if entity.identity:
        ownership_sql = (ROOT / "warehouse/prepare_ownership.sql").read_text()
        ownership_join = """
        left join ownership_rejections o on o.file_id = s.file_id
            and o.source_row = s.source_row and o.array_index = s.array_index
        """
        signature_owner_filter = """
        join ownership_policy p on p.transaction_key = s.entity_key
        where p.expected_owner is null or p.expected_owner = s.owner_key
        """
    db.execute(
        (ROOT / "warehouse/prepare_publication.sql").read_text().format(
            feed=entity.feed, key=entity.key, staging=entity.staging, target=entity.target,
            select_columns=selected + ", false as is_disputed",
            tie_break=entity.tie_break,
            ownership_sql=ownership_sql, ownership_join=ownership_join,
            ownership_where="o.file_id is null" if entity.identity else "true",
            owner_column=entity.identity or "''", signature_owner_filter=signature_owner_filter,
        )
    )


def merge(db, entity, target, source):
    columns = entity.stored_columns
    db.execute(
        (ROOT / "warehouse/publish_merge.sql").read_text().format(
            target=target, source=source, key=entity.key,
            assignments=", ".join(f"{name} = s.{name}" for name in columns[1:]),
            columns=", ".join(columns), values=", ".join(f"s.{name}" for name in columns),
        )
    )


def reconcile_updates(db, entity, work_table):
    mismatches = " or ".join(
        f"t.{column} is distinct from s.{column}" for column in entity.stored_columns[1:]
    )
    if db.execute(
        f"""
        select s.{entity.key}
        from {work_table} s left join {entity.target} t on t.{entity.key} = s.{entity.key}
        group by s.{entity.key}
        having count(t.{entity.key}) <> 1 or sum(case when {mismatches} then 1 else 0 end) > 0
        limit 1
        """
    ).fetchone():
        raise RuntimeError(f"Published {entity.feed} do not reconcile to selected occurrences")


def record_acceptance(db, entity, work_table):
    """Record the accepted STG occurrence in the same transaction as the serving write."""
    stage_name = entity.staging.rsplit(".", 1)[-1]
    array_match = f"and {stage_name}.array_index = s.array_index" if entity.identity else ""
    db.execute(f"""
        update {entity.staging} set was_published = true
        from {work_table} s
        where {stage_name}.file_id = s.file_id and {stage_name}.source_row = s.source_row
        {array_match}
    """)


def merge_entity(db, entity):
    conflicts = f"select {entity.key}, event_ts from batch_conflicts"
    disputes = conflicts
    if entity.identity:
        conflicts += " union select transaction_key, event_ts from ownership_rejections"
        disputes += """
            union select o.transaction_key, o.event_ts from ownership_rejections o
            left join ops.redemption_owner_resolutions r on r.transaction_key = o.transaction_key
            where r.transaction_key is null
        """
    db.execute(
        f"""
        merge into ops.event_conflicts t using ({conflicts}) s
           on t.feed = '{entity.feed}' and t.entity_key = s.{entity.key} and t.event_ts = s.event_ts
        when not matched then insert (feed, entity_key, event_ts)
        values ('{entity.feed}', s.{entity.key}, s.event_ts)
        """
    )
    target_name = entity.target.rsplit(".", 1)[-1]
    db.execute(
        f"""
        update {entity.target} set is_disputed = true, updated_at = current_timestamp
        from ({disputes}) c where {target_name}.{entity.key} = c.{entity.key}
            and {target_name}.event_ts = c.event_ts and not {target_name}.is_disputed
        """
    )
    merge(db, entity, entity.target, "select * from accepted_updates")
    reconcile_updates(db, entity, "accepted_updates")
    record_acceptance(db, entity, "accepted_updates")


def mark_published(db, entity):
    persist_metrics(db)
    persist_signatures(db, entity)
    db.execute(
        """
        update ops.ingestion_audit set status = 'PUBLISHED', last_success = 'PUBLISHED',
            updated_at = current_timestamp, error = null
        where file_id in (select file_id from pending_files)
        """
    )


def publish_members(db, fault=None):
    prepare(db, MEMBERS)
    prepare_metrics(db, MEMBERS)
    prepare_moves(db)
    with transaction(db):
        merge_entity(db, MEMBERS)
        delete_previous_countries(db)
        if fault:
            fault("after_country_delete")
        publish_countries(db, COUNTRY_COLUMNS)
        mark_published(db, MEMBERS)


def publish_redemptions(db, *, snowflake=False):
    prepare(db, REDEMPTIONS)
    prepare_metrics(db, REDEMPTIONS, snowflake=snowflake)
    with transaction(db):
        merge_entity(db, REDEMPTIONS)
        db.execute(
            """
            merge into ops.redemption_owner_occurrences t using (
                select r.* from ownership_rejections r join pending_files p on p.file_id = r.file_id
            ) s on t.file_id = s.file_id and t.source_row = s.source_row
                and t.array_index = s.array_index
            when not matched then insert (
                transaction_key, member_key, event_ts, file_id, source_row, array_index,
                accepted_file_id, accepted_source_row, accepted_array_index
            ) values (
                s.transaction_key, s.member_key, s.event_ts, s.file_id, s.source_row, s.array_index,
                s.accepted_file_id, s.accepted_source_row, s.accepted_array_index
            )
            """
        )
        mark_published(db, REDEMPTIONS)
