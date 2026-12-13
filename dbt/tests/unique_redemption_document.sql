{{ config(tags=['full_reconciliation']) }}

select file_id, source_row
from {{ ref('stg_redemption_documents') }}
group by file_id, source_row
having count(*) > 1 or file_id is null or source_row is null
