{{ config(materialized='incremental', incremental_strategy='delete+insert',
          unique_key=['file_id', 'source_row'], full_refresh=false) }}

{% set checks = [
    "case when structural_error is not null then structural_error "
        ~ "when payload is null then 'INVALID_JSON' "
        ~ "when " ~ json_type('payload') ~ " not in ('OBJECT') then 'PARENT_NOT_OBJECT' end",
    "case when member_id is null or length(member_id) > 18 then 'INVALID_MEMBER_ID' end",
    "case when feed_date is null or feed_date <> business_date then 'INVALID_FEED_DATE' end",
    "case when coalesce(" ~ json_type('items') ~ ", '') <> 'ARRAY' then 'INVALID_REDEMPTION_ARRAY' end"
] %}
with parsed as (
    select r.file_id, r.source_row, r.event_ts, r.business_date, r.batch_id, r.file_name, r.checksum,
           r.loaded_at, r.source_system, r.structural_error,
           r.raw_payload as payload
    from {{ source('raw', 'redemptions') }} r
    join {{ source('ops', 'ingestion_audit') }} a on a.file_id = r.file_id
    {% if is_incremental() %}
    where a.last_success = 'RAW_LOADED'
    {% endif %}
), extracted as (
    select *,
           {{ json_value('payload', 'redemptions') }} as items,
           {{ json_string('payload', 'member_id') }} as member_id,
           {{ strict_date(json_string('payload', 'feed_date')) }} as feed_date
    from parsed
), validated as (
    select *, {{ codes(checks) }} as errors
    from extracted
)
select file_id, source_row, event_ts, business_date, batch_id, file_name, checksum, loaded_at,
       source_system, payload, items, member_id, feed_date, errors,
       {{ array_length('errors') }} = 0 as is_valid,
       case when {{ array_length('errors') }} = 0 then
           {{ 'array_size' if target.type == 'snowflake' else 'json_array_length' }}(items)
       else 0 end as transaction_count
from validated
