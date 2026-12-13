create table if not exists gold.fact_redemption (
    transaction_key varchar primary key,
    member_key varchar not null,
    txn_id varchar not null,
    partner varchar not null,
    txn_date date not null,
    feed_date date not null,
    miles bigint not null,
    status varchar not null,
    event_ts timestamp not null,
    file_id varchar not null,
    source_row bigint not null,
    array_index bigint not null,
    record_hash varchar not null,
    is_disputed boolean not null default false,
    created_at timestamptz not null default current_timestamp,
    updated_at timestamptz not null default current_timestamp
);

create view if not exists gold.redemption_with_current_member as
select r.transaction_key, r.member_key, r.txn_id, r.partner, r.txn_date, r.feed_date,
       r.miles, r.status, r.event_ts, r.is_disputed,
       m.country_code as current_member_country, m.tier_code as current_member_tier
from gold.fact_redemption r
left join gold.dim_member m on r.member_key = m.member_key;

create table if not exists ops.redemption_owner_resolutions (
    transaction_key varchar primary key,
    member_key varchar not null,
    actor varchar not null,
    reason varchar not null,
    resolved_at timestamptz not null default current_timestamp
);

create table if not exists ops.redemption_owner_occurrences (
    transaction_key varchar not null,
    member_key varchar not null,
    event_ts timestamp not null,
    file_id varchar not null,
    source_row bigint not null,
    array_index bigint not null,
    accepted_file_id varchar,
    accepted_source_row bigint,
    accepted_array_index bigint,
    detected_at timestamptz not null default current_timestamp,
    primary key (file_id, source_row, array_index)
);

create view if not exists ops.redemption_ownership_conflicts as
select 'OWNER_MISMATCH' as conflict_type, c.*,
       case when r.member_key is null then 'OPEN'
            when r.member_key = c.member_key then 'CONFIRMED_OWNER'
            else 'REJECTED_OWNER' end as resolution_status,
       r.member_key as confirmed_member_key, r.actor, r.reason, r.resolved_at
from ops.redemption_owner_occurrences c
left join ops.redemption_owner_resolutions r on r.transaction_key = c.transaction_key;
