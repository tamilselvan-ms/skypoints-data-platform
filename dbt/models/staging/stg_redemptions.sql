{{ config(materialized='incremental', incremental_strategy='delete+insert',
          unique_key=['file_id', 'source_row', 'array_index'],
          on_schema_change='append_new_columns', full_refresh=false) }}

{% set checks = [
    "case when " ~ json_type('item') ~ " <> 'OBJECT' then 'TRANSACTION_NOT_OBJECT' end",
    "case when txn_id is null then 'MISSING_TXN_ID' end",
    "case when partner is null then 'MISSING_PARTNER' end",
    "case when txn_date is null then 'INVALID_TXN_DATE' when txn_date > feed_date then 'TXN_AFTER_FEED' end",
    "case when miles is null then 'INVALID_MILES' end",
    "case when status is null or status not in ('PENDING', 'COMPLETED') then 'INVALID_STATUS' end"
] %}

with pending as (
    select d.file_id, d.source_row, d.event_ts, d.business_date, d.batch_id, d.file_name, d.checksum,
           d.loaded_at, d.source_system, d.items, d.member_id, d.feed_date
    from {{ ref('stg_redemption_documents') }} d
    join {{ source('ops', 'ingestion_audit') }} a on a.file_id = d.file_id
    where d.is_valid
    {% if is_incremental() %}
    and a.last_success = 'RAW_LOADED'
    {% endif %}
), flattened as (
    select p.file_id, p.source_row, p.event_ts, p.business_date, p.batch_id, p.file_name, p.checksum,
           p.loaded_at, p.source_system, p.member_id, p.feed_date, f.value as item,
           {% if target.type == 'snowflake' %}
           f.index as array_index
           from pending p, lateral flatten(input => p.items) f
           {% else %}
           cast(f.key as bigint) as array_index
           from pending p, lateral json_each(p.items) f
           {% endif %}
), extracted as (
    select *,
        concat(source_system, ':', member_id) as member_key,
        {{ json_string('item', 'txn_id') }} as txn_id,
        {{ json_string('item', 'partner') }} as partner,
        upper({{ json_string('item', 'status') }}) as status,
        {{ strict_date(json_string('item', 'txn_date')) }} as txn_date,
        {{ json_text('item', 'miles_redeemed') }} as raw_miles,
        {{ json_type(json_value('item', 'miles_redeemed')) }} as miles_type
    from flattened
), typed as (
    select *,
           case when miles_type in (
                    {% if target.type == 'snowflake' %}'INTEGER', 'DECIMAL'
                    {% else %}'BIGINT', 'UBIGINT'{% endif %}
                )
                and {{ matches('raw_miles', '[0-9]{1,19}') }}
                then
                {% if target.type == 'snowflake' %}
                case when try_to_number(raw_miles) <= 9223372036854775807
                     then try_to_number(raw_miles) end
                {% else %}
                try_cast(raw_miles as bigint)
                {% endif %}
           end as miles
    from extracted
), validated as (
    select *, {{ codes(checks) }} as errors
    from typed
)
select {{ canonical_hash(['partner', 'txn_id']) }} as transaction_key,
       member_key, txn_id, partner, txn_date, feed_date, miles, status, event_ts, file_id,
       source_row, array_index, business_date, batch_id, file_name, checksum, loaded_at,
       errors, {{ array_length('errors') }} = 0 as is_valid,
       array_to_string(errors, ', ') as validation_comments,
       {{ canonical_hash(['member_key', 'txn_date', 'miles', 'status'], dates=['txn_date']) }}
           as record_hash,
       false as was_published
from validated
