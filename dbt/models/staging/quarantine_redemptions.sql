{{ config(materialized='view') }}

select s.*, r.raw_record
from {{ ref('stg_redemptions') }} s
join {{ source('raw', 'redemptions') }} r using (file_id, source_row)
where not s.is_valid
