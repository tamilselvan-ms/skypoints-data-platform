create file format if not exists raw.text_records
    type = csv compression = auto field_delimiter = none
    field_optionally_enclosed_by = none escape_unenclosed_field = none
    empty_field_as_null = false skip_blank_lines = false replace_invalid_characters = false;

create stage if not exists raw.assessment_stage
    file_format = raw.text_records
    encryption = (type = 'SNOWFLAKE_SSE');

create table if not exists ops.copy_failures (
    batch_id varchar not null,
    query_id varchar,
    error_class varchar not null,
    recorded_at timestamp_ltz default current_timestamp
);

create table if not exists ops.cloud_manifest_files (
    file_id varchar not null,
    object_path varchar not null,
    object_version varchar not null,
    source_system varchar not null,
    feed varchar not null,
    business_date date not null,
    event_ts timestamp_ntz not null,
    checksum varchar not null,
    expected_physical_records bigint not null,
    expected_staged_name varchar not null,
    stage_kind varchar not null,
    manifest_hash varchar,
    producer varchar,
    registered_at timestamp_ltz not null default current_timestamp,
    primary key (file_id, object_path, object_version)
);

create table if not exists ops.cloud_copy_files (
    batch_id varchar not null,
    file_id varchar not null,
    object_path varchar not null,
    object_version varchar not null,
    copy_query_id varchar not null,
    actual_staged_name varchar,
    copied_records bigint not null,
    distinct_source_rows bigint not null,
    copy_result varchar not null,
    recorded_at timestamp_ltz not null default current_timestamp,
    primary key (file_id, copy_query_id)
);
