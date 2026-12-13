{{ config(materialized='view') }}

select s.member_key, s.event_ts as rejected_event_ts, m.event_ts as accepted_event_ts,
       s.errors, s.file_id, s.source_row
from {{ ref('stg_members') }} s
join {{ source('gold', 'dim_member') }} m on s.member_key = m.member_key
where not s.is_valid and s.event_ts > m.event_ts
