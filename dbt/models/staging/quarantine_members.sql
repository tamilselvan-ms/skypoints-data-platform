{{ config(materialized='view') }}

select s.*, r.raw_record, r.raw_payload
from {{ ref('stg_members') }} s
join {{ source('raw', 'members') }} r using (file_id, source_row)
where not s.is_valid
