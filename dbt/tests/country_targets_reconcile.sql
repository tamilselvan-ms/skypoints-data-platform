{{ config(tags=['full_reconciliation']) }}

select member_key from {{ source('ops', 'country_reconciliation') }}
