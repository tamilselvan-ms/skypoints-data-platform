create or replace temporary table pending_files as
select file_id from ops.ingestion_audit where feed = '{feed}' and last_success = 'STAGED';

create or replace temporary table affected_keys as
select distinct s.{key} from {staging} s join pending_files using (file_id)
where s.is_valid;

create or replace temporary table eligible_history as
select s.* from {staging} s
join affected_keys k on k.{key} = s.{key}
join ops.ingestion_audit a on a.file_id = s.file_id
where s.is_valid and a.last_success in ('STAGED', 'PUBLISHED', 'COMPLETED');

{ownership_sql}

create or replace temporary table batch_conflicts as
select s.{key}, s.event_ts from eligible_history s
{ownership_join}
where {ownership_where}
group by s.{key}, s.event_ts having count(distinct s.record_hash) > 1;

create or replace temporary table accepted_updates as
select {select_columns}
from eligible_history s
{ownership_join}
left join batch_conflicts c on s.{key} = c.{key} and s.event_ts = c.event_ts
left join {target} t on s.{key} = t.{key}
where {ownership_where}
  and c.event_ts is null and (t.event_ts is null or s.event_ts > t.event_ts)
qualify row_number() over (
    partition by s.{key} order by s.event_ts desc, s.file_id, s.source_row {tie_break}
) = 1;
