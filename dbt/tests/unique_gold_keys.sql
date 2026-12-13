{{ config(tags=['full_reconciliation']) }}

select 'member' as entity, member_key as entity_key
from {{ source('gold', 'dim_member') }} group by member_key having count(*) > 1
union all
select 'redemption' as entity, transaction_key as entity_key
from {{ source('gold', 'fact_redemption') }} group by transaction_key having count(*) > 1
