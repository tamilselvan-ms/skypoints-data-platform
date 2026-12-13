{{ config(materialized='incremental', incremental_strategy='delete+insert',
          unique_key=['file_id', 'source_row'], on_schema_change='append_new_columns',
          full_refresh=false) }}

{% set dimensions = ['member_id', 'member_name', 'enrollment_date', 'last_flight_date',
                     'tier_code', 'agent_name', 'state', 'country', 'post_code', 'dob',
                     'is_active', 'member_type'] %}
{% set checks = [
    'structural_error',
    "case when member_name is null then 'MISSING_NAME' when length(member_name) > 255 then 'NAME_TOO_LONG' end",
    "case when member_id is null then 'MISSING_ID' when length(member_id) > 18 then 'ID_TOO_LONG' end",
    "case when enrollment_date is null then 'MISSING_ENROLLMENT' when enrolled is null then 'INVALID_ENROLLMENT' when enrolled > business_date then 'FUTURE_ENROLLMENT' end",
    "case when last_flight_date is not null and flight is null then 'INVALID_FLIGHT' when flight > business_date then 'FUTURE_FLIGHT' when flight < enrolled then 'FLIGHT_BEFORE_ENROLLMENT' end",
    "case when dob is not null and birth is null then 'INVALID_DOB' when birth > enrolled then 'DOB_AFTER_ENROLLMENT' end",
    "case when length(tier_code) > 5 then 'TIER_TOO_LONG' end",
    "case when length(agent_name) > 255 then 'AGENT_TOO_LONG' end",
    "case when length(state) > 5 then 'STATE_TOO_LONG' end",
    "case when length(country) > 5 then 'COUNTRY_TOO_LONG' end",
    "case when length(is_active) > 1 then 'ACTIVE_TOO_LONG' end",
    "case when post_code is not null and not " ~ matches('post_code', '[0-9]{1,5}') ~ " then 'INVALID_POST_CODE' end"
] %}

with normalized as (
    select r.file_id, r.source_row, r.source_system, r.file_name, r.checksum,
           r.business_date, r.event_ts, r.batch_id, r.loaded_at, r.structural_error,
           {% for field in dimensions %}
           {{ trimmed(json_text('r.raw_payload', field)) }} as {{ field }}{{ ',' if not loop.last }}
           {% endfor %}
    from {{ source('raw', 'members') }} r
    join {{ source('ops', 'ingestion_audit') }} audit on r.file_id = audit.file_id
    {% if is_incremental() %}
    where audit.last_success = 'RAW_LOADED'
    {% endif %}
), typed as (
    select n.*, {{ strict_date('enrollment_date') }} as enrolled,
           {{ strict_date('last_flight_date') }} as flight,
           {{ strict_date('dob', 'MMDDYYYY') }} as birth,
           coalesce(c.country_code, 'UNK') as country_code, c.alias as matched_alias
    from normalized n
    left join {{ ref('country_map') }} c on upper(n.country) = c.alias
), validated as (
    select *,
           {{ codes(checks) }} as errors,
           {{ codes(["case when country is null then 'MISSING_COUNTRY'"
                     ~ " when matched_alias is null then 'UNKNOWN_COUNTRY' end"]) }} as warnings,
           datediff('year', birth, business_date) as years
    from typed
)
select case when member_id is not null then concat(source_system, ':', member_id) end
       as member_key, member_id, member_name,
       enrolled as enrollment_date, flight as last_flight_date, tier_code, agent_name, state,
       country as country_raw, country_code, post_code, birth as dob, is_active, member_type,
       years - case when {{ year_anniversary('birth', 'years') }} > business_date then 1 else 0 end
           as age,
       case when flight is null then null when datediff('day', flight, business_date) > 90
            then 'Y' else 'N' end as stale_member,
       business_date as as_of_date, file_id, source_row, source_system, file_name, checksum,
       event_ts, batch_id, loaded_at, structural_error, errors, warnings,
       {{ array_length('errors') }} = 0 as is_valid,
       concat_ws(' | ', nullif(array_to_string(errors, ', '), ''),
                         nullif(array_to_string(warnings, ', '), '')) as validation_comments,
       {{ canonical_hash(['member_id', 'member_name', 'enrolled', 'flight', 'tier_code',
                          'agent_name', 'state', 'country_code', 'post_code', 'birth',
                          'is_active', 'member_type'],
                          dates=['enrolled', 'flight', 'birth']) }} as record_hash,
       false as was_published
from validated
