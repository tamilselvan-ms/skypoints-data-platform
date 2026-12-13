{{ config(tags=['full_reconciliation']) }}

select 'member' as entity, m.member_key as entity_key
from {{ source('gold', 'dim_member') }} m
left join {{ ref('stg_members') }} s
    on m.file_id = s.file_id and m.source_row = s.source_row
where s.is_valid is distinct from true or m.record_hash is distinct from s.record_hash
union all
select 'redemption' as entity, r.transaction_key as entity_key
from {{ source('gold', 'fact_redemption') }} r
left join {{ ref('stg_redemptions') }} s
   on r.file_id = s.file_id and r.source_row = s.source_row and r.array_index = s.array_index
where s.is_valid is distinct from true or r.record_hash is distinct from s.record_hash
