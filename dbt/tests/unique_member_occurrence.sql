{{ config(tags=['full_reconciliation']) }}

select file_id, source_row
from {{ ref('stg_members') }}
group by file_id, source_row
having count(*) > 1
