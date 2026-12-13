create or replace temporary table ownership_policy as
select k.transaction_key, coalesce(r.member_key, t.member_key) as expected_owner,
       t.file_id as accepted_file_id, t.source_row as accepted_source_row,
       t.array_index as accepted_array_index
from affected_keys k
left join gold.fact_redemption t on t.transaction_key = k.transaction_key
left join ops.redemption_owner_resolutions r on r.transaction_key = k.transaction_key;

create or replace temporary table ownership_rejections as
with unresolved_owners as (
    select h.entity_key, h.owner_key from ops.event_signatures h
    join ownership_policy p on p.transaction_key = h.entity_key
    where h.feed = 'redemptions' and p.expected_owner is null
    union all
    select s.entity_key, s.owner_key from pending_signatures s
    join ownership_policy p on p.transaction_key = s.entity_key
    where p.expected_owner is null
), competing_keys as (
    select entity_key from unresolved_owners group by entity_key
    having count(distinct owner_key) > 1
)
select s.transaction_key, s.member_key, s.event_ts, s.file_id, s.source_row, s.array_index,
       p.accepted_file_id, p.accepted_source_row, p.accepted_array_index
from pending_events s
join ownership_policy p on p.transaction_key = s.transaction_key
left join competing_keys c on c.entity_key = s.transaction_key
where s.member_key <> p.expected_owner
   or (p.expected_owner is null and c.entity_key is not null);
