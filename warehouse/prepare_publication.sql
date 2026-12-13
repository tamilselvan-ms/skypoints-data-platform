create or replace temporary table pending_files as
select file_id from ops.ingestion_audit where feed = '{feed}' and last_success = 'STAGED';

create or replace temporary table pending_events as
select s.* from {staging} s join pending_files p on p.file_id = s.file_id
where s.is_valid;

create or replace temporary table affected_keys as
select distinct {key} from pending_events;

create or replace temporary table pending_signatures as
select distinct {key} as entity_key, event_ts, record_hash, {owner_column} as owner_key
from pending_events;

create or replace temporary table pending_times as
select distinct entity_key, event_ts from pending_signatures;

create or replace temporary table historical_signatures as
select h.entity_key, h.event_ts, h.record_hash, h.owner_key
from ops.event_signatures h
join pending_times p on p.entity_key = h.entity_key and p.event_ts = h.event_ts
where h.feed = '{feed}';

{ownership_sql}

create or replace temporary table batch_conflicts as
with signatures as (
    select entity_key, event_ts, record_hash, owner_key from pending_signatures
    union all
    select entity_key, event_ts, record_hash, owner_key from historical_signatures
)
select s.entity_key as {key}, s.event_ts
from signatures s
{signature_owner_filter}
group by s.entity_key, s.event_ts having count(distinct s.record_hash) > 1;

create or replace temporary table accepted_updates as
select {select_columns}
from pending_events s
{ownership_join}
left join batch_conflicts c on s.{key} = c.{key} and s.event_ts = c.event_ts
left join {target} t on s.{key} = t.{key}
where {ownership_where}
  and c.event_ts is null and (t.event_ts is null or s.event_ts > t.event_ts)
qualify row_number() over (
    partition by s.{key} order by s.event_ts desc, s.file_id, s.source_row {tie_break}
) = 1;
