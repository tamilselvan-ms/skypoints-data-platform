create table if not exists gold.dim_member (
    member_key varchar primary key,
    member_id varchar(18) not null,
    member_name varchar(255) not null,
    enrollment_date date not null,
    last_flight_date date,
    tier_code varchar(5),
    agent_name varchar(255),
    state varchar(5),
    country_raw varchar(5),
    country_code varchar(3) not null,
    post_code varchar(5),
    dob date,
    is_active varchar(1),
    member_type varchar,
    age integer,
    stale_member varchar(1),
    as_of_date date not null,
    event_ts timestamp not null,
    file_id varchar not null,
    source_row bigint not null,
    record_hash varchar not null,
    is_disputed boolean not null default false,
    created_at timestamptz not null default current_timestamp,
    updated_at timestamptz not null default current_timestamp
);

create table if not exists ops.event_conflicts (
    feed varchar not null,
    entity_key varchar not null,
    event_ts timestamp not null,
    detected_at timestamptz not null default current_timestamp,
    primary key (feed, entity_key, event_ts)
);

create view if not exists ops.duplicate_member_names as
select member_name, count(*) as canonical_members
from gold.dim_member
group by member_name
having count(*) > 1;
