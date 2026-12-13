{{ config(materialized='view') }}

select d.*, r.raw_record, array_to_string(d.errors, ', ') as validation_comments
from {{ ref('stg_redemption_documents') }} d
join {{ source('raw', 'redemptions') }} r using (file_id, source_row)
where not d.is_valid
