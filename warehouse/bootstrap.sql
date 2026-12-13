create schema if not exists raw;
create schema if not exists stg;
create schema if not exists gold;
create schema if not exists ref;
create schema if not exists ops;

create table if not exists ops.ingestion_audit (
    file_id varchar primary key,
    source_system varchar not null,
    feed varchar not null,
    file_name varchar not null,
    source_version varchar,
    checksum varchar not null,
    business_date date not null,
    event_ts timestamp not null,
    batch_id varchar not null,
    status varchar not null,
    last_success varchar not null,
    attempts integer not null,
    raw_count bigint,
    error varchar,
    updated_at timestamptz default current_timestamp
);

create table if not exists raw.members (
    file_id varchar not null,
    source_row bigint not null,
    source_system varchar not null,
    file_name varchar not null,
    checksum varchar not null,
    business_date date not null,
    event_ts timestamp not null,
    batch_id varchar not null,
    raw_record varchar not null,
    raw_payload json,
    structural_error varchar,
    loaded_at timestamptz default current_timestamp,
    primary key (file_id, source_row)
);

create table if not exists raw.redemptions (
    file_id varchar not null,
    source_row bigint not null,
    source_system varchar not null,
    file_name varchar not null,
    checksum varchar not null,
    business_date date not null,
    event_ts timestamp not null,
    batch_id varchar not null,
    raw_record varchar not null,
    raw_payload json,
    structural_error varchar,
    loaded_at timestamptz default current_timestamp,
    primary key (file_id, source_row)
);

create table if not exists ops.file_metrics (
    file_id varchar primary key,
    source_occurrences bigint not null,
    valid_documents bigint,
    rejected_documents bigint,
    valid_events bigint not null,
    rejected_events bigint not null,
    accepted_events bigint not null,
    duplicate_events bigint not null,
    older_events bigint not null,
    conflict_events bigint not null,
    superseded_events bigint not null
);

create table if not exists ops.event_signatures (
    feed varchar not null,
    entity_key varchar not null,
    event_ts timestamp not null,
    record_hash varchar not null,
    owner_key varchar not null,
    primary key (feed, entity_key, event_ts, record_hash)
);

-- Nullable for files completed before these operational counters were introduced.
alter table ops.file_metrics add column if not exists inserted_events bigint;
alter table ops.file_metrics add column if not exists business_updates bigint;
alter table ops.file_metrics add column if not exists watermark_only_updates bigint;
alter table ops.file_metrics add column if not exists country_migrations bigint;

create table if not exists ops.signature_ledger_state (
    feed varchar primary key,
    rebuilt_at timestamptz not null default current_timestamp
);
