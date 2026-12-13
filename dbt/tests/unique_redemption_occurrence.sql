{{ config(tags=['full_reconciliation']) }}

select file_id, source_row, array_index
from {{ ref('stg_redemptions') }}
group by file_id, source_row, array_index
having count(*) > 1
