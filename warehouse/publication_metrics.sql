create or replace temporary table pending_event_outcomes as
with occurrences as (
    select s.file_id, s.source_row, s.{key} as entity_key, s.event_ts, s.record_hash,
           s.is_valid, {array_index} as occurrence_index, {country_column} as candidate_country
    from {staging} s join pending_files p on p.file_id = s.file_id
), ordered as (
    select *,
           row_number() over (
               partition by entity_key, event_ts, record_hash
               order by file_id, source_row, occurrence_index
           ) as duplicate_rank
    from occurrences
)
select s.file_id, case
    when not s.is_valid then 'REJECTED'
    {ownership_outcome}
    when c.event_ts is not null then 'CONFLICT'
    when u.file_id = s.file_id and u.source_row = s.source_row {match_array_index} then 'ACCEPTED'
    when s.duplicate_rank > 1 or h.entity_key is not null then 'DUPLICATE'
    when s.event_ts <= t.event_ts then 'OLDER'
    else 'SUPERSEDED'
end as outcome,
case when t.event_ts is null then 'INSERT'
     when s.record_hash = t.record_hash then 'WATERMARK_ONLY'
     else 'BUSINESS_UPDATE' end as change_type,
{migration_flag} as country_migration
from ordered s
left join batch_conflicts c on c.{key} = s.entity_key and c.event_ts = s.event_ts
left join accepted_updates u on u.{key} = s.entity_key
{ownership_join}
left join historical_signatures h
    on h.entity_key = s.entity_key and h.event_ts = s.event_ts and h.record_hash = s.record_hash
left join {target} t on t.{key} = s.entity_key;
