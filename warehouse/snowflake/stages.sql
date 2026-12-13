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
