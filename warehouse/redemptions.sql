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
