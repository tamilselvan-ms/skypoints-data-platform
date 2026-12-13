insert into raw.members (
    file_id, source_row, source_system, file_name, checksum, business_date, event_ts,
    batch_id, raw_record, raw_payload, structural_error
)
with lines as (
    select p.file_id, c.line_no, c.original_record, split(rtrim(c.original_record, chr(13)), '|') parts
    from copy_buffer c join load_manifest p on c.staged_name = p.staged_name
    join ops.ingestion_audit a using (file_id)
    where a.last_success = 'DISCOVERED' and a.feed = 'members'
), fields as (
    select file_id, line_no,
           transform(array_slice(parts, 2, array_size(parts)),
                     x -> regexp_replace(lower(trim(x::varchar)), '[[:space:]]+', '_')) as headers
    from lines
    where line_no = 1 and get(parts, 0)::varchar = '' and get(parts, 1)::varchar = 'H'
), valid_headers as (
    select file_id, headers
    from fields
    where array_size(headers) in (10, 11)
        and array_size(headers) = array_size(array_distinct(headers))
        and array_size(array_except(array_construct(
            'member_name','member_id','enrollment_date','last_flight_date','tier_code',
            'agent_name','state','country','dob','is_active'
        ), headers)) = 0
        and array_size(array_except(headers, array_construct(
            'member_name','member_id','enrollment_date','last_flight_date','tier_code',
            'agent_name','state','country','dob','is_active','post_code'
        ))) = 0
), repeated_headers as (
    select file_id, min(line_no) as first_repeated_header
    from lines
    where line_no > 1 and get(parts, 0)::varchar = '' and get(parts, 1)::varchar = 'H'
    group by file_id
), classified as (
    select l.file_id, l.line_no, l.original_record, l.parts, h.headers,
        case
            when get(l.parts, 0)::varchar = '' and get(l.parts, 1)::varchar = 'H'
                then 'UNEXPECTED_HEADER'
            when coalesce(get(l.parts, 0)::varchar, '#') <> ''
                or coalesce(get(l.parts, 1)::varchar, '#') <> 'D' then 'UNEXPECTED_RECORD_TYPE'
            when h.file_id is null or h2.first_repeated_header <= l.line_no then 'MISSING_VALID_HEADER'
            when array_size(l.parts) <> array_size(h.headers) + 2 then 'DETAIL_FIELD_COUNT'
        end as structural_error
    from lines l left join valid_headers h on l.file_id = h.file_id
    left join repeated_headers h2 on h2.file_id = l.file_id
    where l.line_no <> 1 or h.file_id is null
)
select c.file_id, c.line_no, a.source_system, a.file_name, a.checksum, a.business_date,
       a.event_ts, a.batch_id, coalesce(c.original_record, ''),
       case when c.structural_error is null then object_construct(
           {field_bindings}
       ) end, c.structural_error
from classified c join ops.ingestion_audit a on a.file_id = c.file_id;
