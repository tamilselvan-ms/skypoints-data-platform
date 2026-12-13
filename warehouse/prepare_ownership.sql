create or replace temporary table ownership_rejections as
with competing_keys as (
    select transaction_key
    from eligible_history
    group by transaction_key having count(distinct member_key) > 1
), evaluated as (
    select s.transaction_key, s.member_key, s.event_ts, s.file_id, s.source_row, s.array_index,
           coalesce(r.member_key, t.member_key) as expected_owner,
           t.file_id as accepted_file_id, t.source_row as accepted_source_row,
           t.array_index as accepted_array_index, c.transaction_key as competing_key
    from eligible_history s
    left join gold.fact_redemption t on t.transaction_key = s.transaction_key
    left join ops.redemption_owner_resolutions r on r.transaction_key = s.transaction_key
    left join competing_keys c on c.transaction_key = s.transaction_key
)
select transaction_key, member_key, event_ts, file_id, source_row, array_index,
       accepted_file_id, accepted_source_row, accepted_array_index
from evaluated
where member_key <> expected_owner or (expected_owner is null and competing_key is not null);
