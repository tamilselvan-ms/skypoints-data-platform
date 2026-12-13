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

create or replace temporary table batch_conflicts as
select {key}, event_ts from eligible_history
group by {key}, event_ts having count(distinct record_hash) > 1
{identity_conflicts};

create or replace temporary table accepted_updates as
select {select_columns}
from eligible_history s
left join batch_conflicts c on s.{key} = c.{key} and s.event_ts = c.event_ts
left join {target} t on s.{key} = t.{key}
where c.event_ts is null and (t.event_ts is null or s.event_ts > t.event_ts)
qualify row_number() over (
    partition by s.{key} order by s.event_ts desc, s.file_id, s.source_row {tie_break}
) = 1;
