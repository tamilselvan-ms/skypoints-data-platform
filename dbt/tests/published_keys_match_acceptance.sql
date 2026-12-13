{{ config(tags=['full_reconciliation']) }}

with expected_members as (
    select s.member_key, s.file_id, s.source_row, s.event_ts
    from {{ ref('stg_members') }} s
    join {{ source('ops', 'ingestion_audit') }} a on s.file_id = a.file_id
    where s.was_published and a.last_success in ('PUBLISHED', 'COMPLETED')
    qualify row_number() over (partition by s.member_key order by s.event_ts desc) = 1
), expected_redemptions as (
    select s.transaction_key, s.file_id, s.source_row, s.array_index, s.event_ts
    from {{ ref('stg_redemptions') }} s
    join {{ source('ops', 'ingestion_audit') }} a on s.file_id = a.file_id
    left join {{ source('ops', 'redemption_owner_resolutions') }} r
        on s.transaction_key = r.transaction_key
    where s.was_published and a.last_success in ('PUBLISHED', 'COMPLETED')
    -- An audited owner change can accept another occurrence at the same watermark.
    qualify row_number() over (
        partition by s.transaction_key order by s.event_ts desc,
            case when s.member_key = r.member_key then 0 else 1 end
    ) = 1
), acceptance_counts as (
    select file_id, count(*) as marked_events from {{ ref('stg_members') }}
    where was_published group by file_id
    union all
    select file_id, count(*) as marked_events from {{ ref('stg_redemptions') }}
    where was_published group by file_id
)
select 'member' as entity, coalesce(e.member_key, g.member_key) as entity_key,
       case when e.member_key is null then 'UNEXPECTED' when g.member_key is null then 'MISSING'
            else 'STALE_OR_WRONG_LINEAGE' end as issue
from expected_members e
full outer join {{ source('gold', 'dim_member') }} g on e.member_key = g.member_key
where e.file_id is distinct from g.file_id or e.source_row is distinct from g.source_row
   or e.event_ts is distinct from g.event_ts
union all
select 'redemption' as entity, coalesce(e.transaction_key, g.transaction_key) as entity_key,
       case when e.transaction_key is null then 'UNEXPECTED'
            when g.transaction_key is null then 'MISSING' else 'STALE_OR_WRONG_LINEAGE' end as issue
from expected_redemptions e
full outer join {{ source('gold', 'fact_redemption') }} g on e.transaction_key = g.transaction_key
where e.file_id is distinct from g.file_id or e.source_row is distinct from g.source_row
   or e.array_index is distinct from g.array_index or e.event_ts is distinct from g.event_ts
union all
-- Owner adjudication can mark additional occurrences after the original file publication.
select 'file' as entity, m.file_id as entity_key, 'MISSING_ACCEPTANCE_EVIDENCE' as issue
from {{ source('ops', 'file_metrics') }} m left join acceptance_counts a on m.file_id = a.file_id
where m.accepted_events > coalesce(a.marked_events, 0)
