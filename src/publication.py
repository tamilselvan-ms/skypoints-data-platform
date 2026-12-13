"""Set-based event publication. The caller holds the exclusive writer lock."""

from dataclasses import dataclass

from src.countries import delete_previous_countries, prepare_moves, publish_countries
from src.ingestion import ROOT, transaction
from src.metrics import persist_metrics, prepare_metrics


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
    selected = ", ".join(f"s.{name}" for name in (entity.key, *entity.columns))
    identity_conflicts = ""
    if entity.identity:
        identity_conflicts = f"""
        union
        select s.{entity.key}, s.event_ts
        from eligible_history s left join {entity.target} t on t.{entity.key} = s.{entity.key}
        left join (
            select {entity.key} from eligible_history
            group by {entity.key} having count(distinct {entity.identity}) > 1
        ) ownership on ownership.{entity.key} = s.{entity.key}
        where (t.{entity.key} is not null and s.{entity.identity} <> t.{entity.identity})
           or (t.{entity.key} is null and ownership.{entity.key} is not null)
        """
    db.execute(
        (ROOT / "warehouse/prepare_publication.sql").read_text().format(
            feed=entity.feed, key=entity.key, staging=entity.staging, target=entity.target,
            select_columns=selected + ", false as is_disputed",
            tie_break=entity.tie_break, identity_conflicts=identity_conflicts,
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


def merge_entity(db, entity):
    db.execute(
        f"""
        merge into ops.event_conflicts t using batch_conflicts s
           on t.feed = '{entity.feed}' and t.entity_key = s.{entity.key} and t.event_ts = s.event_ts
        when not matched then insert (feed, entity_key, event_ts)
        values ('{entity.feed}', s.{entity.key}, s.event_ts)
        """
    )
    target_name = entity.target.rsplit(".", 1)[-1]
    db.execute(
        f"""
        update {entity.target} set is_disputed = true, updated_at = current_timestamp
        from batch_conflicts c where {target_name}.{entity.key} = c.{entity.key}
            and {target_name}.event_ts = c.event_ts and not {target_name}.is_disputed
        """
    )
    merge(db, entity, entity.target, "select * from accepted_updates")


def mark_published(db):
    persist_metrics(db)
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
        mark_published(db)


def publish_redemptions(db):
    prepare(db, REDEMPTIONS)
    prepare_metrics(db, REDEMPTIONS)
    with transaction(db):
        merge_entity(db, REDEMPTIONS)
        mark_published(db)
