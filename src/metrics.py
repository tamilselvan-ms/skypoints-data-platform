"""Reconcile source grains and classify every pending occurrence before publication."""

from src.ingestion import ROOT

OUTCOMES = ("accepted", "duplicate", "older", "conflict", "superseded", "rejected")
METRIC_FIELDS = (
    "file_id", "source_occurrences", "valid_documents", "rejected_documents", "valid_events",
    "rejected_events", "accepted_events", "duplicate_events", "older_events", "conflict_events",
    "superseded_events",
    "inserted_events", "business_updates", "watermark_only_updates", "country_migrations",
)


def require_occurrence_coverage(db, raw_table, stage_table):
    mismatch = db.execute(f"""
        with occurrences as (
            select r.file_id, r.source_row, 1 as raw_row, 0 as stage_row
            from {raw_table} r join pending_files p on p.file_id = r.file_id
            union all
            select s.file_id, s.source_row, 0, 1
            from {stage_table} s join pending_files p on p.file_id = s.file_id
        )
        select file_id from occurrences group by file_id, source_row
        having source_row is null or sum(raw_row) <> 1 or sum(stage_row) <> 1
        limit 1
    """).fetchone()
    if mismatch:
        raise RuntimeError("Pending RAW-to-STG occurrences do not reconcile")


def require_redemption_children(db, *, snowflake):
    array_size = ("array_size(get(r.raw_payload, 'redemptions'))" if snowflake
                  else "json_array_length(r.raw_payload, '$.redemptions')")
    mismatch = db.execute(f"""
        with expected as (
            select d.file_id, d.source_row, d.transaction_count,
                   case when d.is_valid then {array_size} else 0 end as array_size
            from stg.stg_redemption_documents d join pending_files p on p.file_id = d.file_id
            join raw.redemptions r on r.file_id = d.file_id and r.source_row = d.source_row
        ), staged as (
            select s.file_id, s.source_row, count(*) as occurrences,
                   count(distinct s.array_index) as indexes,
                   min(s.array_index) as first_index, max(s.array_index) as last_index
            from stg.stg_redemptions s join pending_files p on p.file_id = s.file_id
            group by s.file_id, s.source_row
        )
        select 1 from expected e
        full outer join staged s on s.file_id = e.file_id and s.source_row = e.source_row
        where e.file_id is null or e.array_size is null
           or e.transaction_count is distinct from e.array_size
           or e.array_size <> coalesce(s.occurrences, 0)
           or (s.occurrences > 0 and (
               s.indexes <> s.occurrences or s.first_index <> 0
               or s.last_index <> s.occurrences - 1
           ))
        limit 1
    """).fetchone()
    if mismatch:
        raise RuntimeError("Pending redemption array occurrences do not reconcile")


def prepare_metrics(db, entity, *, snowflake=False):
    redemption = entity.feed == "redemptions"
    if redemption:
        require_occurrence_coverage(db, "raw.redemptions", "stg.stg_redemption_documents")
        require_redemption_children(db, snowflake=snowflake)
    else:
        require_occurrence_coverage(db, "raw.members", entity.staging)
    db.execute(
        (ROOT / "warehouse/publication_metrics.sql").read_text().format(
            key=entity.key, staging=entity.staging, target=entity.target,
            array_index="s.array_index" if redemption else "0",
            match_array_index="and u.array_index = s.occurrence_index" if redemption else "",
            country_column="null::varchar" if redemption else "s.country_code",
            migration_flag=(
                "false" if redemption
                else "t.country_code is not null and t.country_code <> s.candidate_country"
            ),
            ownership_outcome="when o.file_id is not null then 'CONFLICT'" if redemption else "",
            ownership_join=(
                "left join ownership_rejections o on o.file_id = s.file_id "
                "and o.source_row = s.source_row and o.array_index = s.occurrence_index"
                if redemption else ""
            ),
        )
    )
    event_counts = ", ".join(
        f"sum(case when outcome = '{metric.upper()}' then 1 else 0 end) as {metric}_events"
        for metric in OUTCOMES
    )
    optional_cte = ""
    optional_join = ""
    source_fields = (
        "coalesce(e.total_events, 0) as source_occurrences, "
        "null::bigint as valid_documents, null::bigint as rejected_documents, "
        "coalesce(e.total_events, 0) as expected_events"
    )
    if redemption:
        optional_cte = """,
        documents as (
            select d.file_id, count(*) as document_count,
                   sum(case when d.is_valid then 1 else 0 end) as valid_documents,
                   sum(case when d.is_valid then 0 else 1 end) as rejected_documents,
                   sum(d.transaction_count) as expected_events
            from stg.stg_redemption_documents d join pending_files p using (file_id)
            group by d.file_id
        )
        """
        optional_join = "left join documents d on p.file_id = d.file_id"
        source_fields = """
            coalesce(d.document_count, 0) as source_occurrences,
            coalesce(d.valid_documents, 0) as valid_documents,
            coalesce(d.rejected_documents, 0) as rejected_documents,
            coalesce(d.expected_events, 0) as expected_events
        """
    db.execute(
        f"""
        create or replace temporary table pending_metrics as
        with events as (
            select file_id, count(*) as total_events, {event_counts},
                sum(case when outcome = 'ACCEPTED' and change_type = 'INSERT'
                         then 1 else 0 end) as inserted_events,
                sum(case when outcome = 'ACCEPTED' and change_type = 'BUSINESS_UPDATE'
                         then 1 else 0 end) as business_updates,
                sum(case when outcome = 'ACCEPTED' and change_type = 'WATERMARK_ONLY'
                         then 1 else 0 end) as watermark_only_updates,
                sum(case when outcome = 'ACCEPTED' and country_migration
                         then 1 else 0 end) as country_migrations
            from pending_event_outcomes group by file_id
        ){optional_cte}
        select p.file_id, {source_fields}, coalesce(e.total_events, 0) as total_events,
               coalesce(e.total_events - e.rejected_events, 0) as valid_events,
               {", ".join(f"coalesce(e.{outcome}_events, 0) as {outcome}_events" for outcome in OUTCOMES)},
               coalesce(e.inserted_events, 0) as inserted_events,
               coalesce(e.business_updates, 0) as business_updates,
               coalesce(e.watermark_only_updates, 0) as watermark_only_updates,
               coalesce(e.country_migrations, 0) as country_migrations,
               a.raw_count
        from pending_files p join ops.ingestion_audit a on p.file_id = a.file_id
        left join events e on p.file_id = e.file_id
        {optional_join}
        """
    )
    invalid = db.execute(
        """
        select file_id from pending_metrics
        where raw_count is distinct from source_occurrences or total_events <> expected_events
           or accepted_events + duplicate_events + older_events + conflict_events + superseded_events
                <> valid_events
           or inserted_events + business_updates + watermark_only_updates <> accepted_events
           or country_migrations > business_updates
        limit 1
        """
    ).fetchone()
    if invalid:
        raise RuntimeError("Publication source counts do not reconcile")


def persist_metrics(db):
    fields = ", ".join(METRIC_FIELDS)
    db.execute(f"insert into ops.file_metrics ({fields}) select {fields} from pending_metrics")
