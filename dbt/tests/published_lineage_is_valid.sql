{{ config(tags=['full_reconciliation']) }}

{% set member_fields = [
    'member_key', 'member_id', 'member_name', 'enrollment_date', 'last_flight_date',
    'tier_code', 'agent_name', 'state', 'country_raw', 'country_code', 'post_code',
    'dob', 'is_active', 'member_type', 'age', 'stale_member', 'as_of_date',
    'event_ts', 'record_hash'
] %}
{% set redemption_fields = [
    'transaction_key', 'member_key', 'txn_id', 'partner', 'txn_date', 'feed_date',
    'miles', 'status', 'event_ts', 'record_hash'
] %}

select 'member' as entity, g.member_key as entity_key
from {{ source('gold', 'dim_member') }} g
left join {{ ref('stg_members') }} s
    on g.file_id = s.file_id and g.source_row = s.source_row
left join {{ source('ops', 'ingestion_audit') }} a on a.file_id = s.file_id
where s.is_valid is distinct from true
    or coalesce(a.last_success, '') not in ('PUBLISHED', 'COMPLETED')
    {% for field in member_fields %}
    or g.{{ field }} is distinct from s.{{ field }}
    {% endfor %}
union all
select 'redemption' as entity, g.transaction_key as entity_key
from {{ source('gold', 'fact_redemption') }} g
left join {{ ref('stg_redemptions') }} s
    on g.file_id = s.file_id and g.source_row = s.source_row and g.array_index = s.array_index
left join {{ source('ops', 'ingestion_audit') }} a on a.file_id = s.file_id
where s.is_valid is distinct from true
    or coalesce(a.last_success, '') not in ('PUBLISHED', 'COMPLETED')
    {% for field in redemption_fields %}
    or g.{{ field }} is distinct from s.{{ field }}
    {% endfor %}
