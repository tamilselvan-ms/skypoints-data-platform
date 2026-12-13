create or replace temporary table resolved_redemption_update as
with owner_events as (
    select s.*
    from stg.stg_redemptions s
    join ops.ingestion_audit a on a.file_id = s.file_id
    where s.transaction_key = {marker} and s.member_key = {marker}
      and s.is_valid and a.last_success in ('PUBLISHED', 'COMPLETED')
), conflicting_times as (
    select event_ts from owner_events
    group by event_ts having count(distinct record_hash) > 1
)
select {columns}, false as is_disputed
from owner_events s
left join conflicting_times c on c.event_ts = s.event_ts
left join gold.fact_redemption t on t.transaction_key = s.transaction_key
where c.event_ts is null and (
    t.event_ts is null or s.event_ts > t.event_ts
    or (s.event_ts = t.event_ts and s.member_key <> t.member_key)
)
qualify row_number() over (
    order by s.event_ts desc, s.file_id, s.source_row, s.array_index
) = 1
