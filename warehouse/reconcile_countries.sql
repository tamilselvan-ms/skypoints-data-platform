with canonical as (
    select {columns} from gold.dim_member {scope}
), routed as (
    select {columns}, target_country from gold.country_members {scope}
)
select coalesce(d.member_key, t.member_key) as member_key
from canonical d
full outer join routed t on d.member_key = t.member_key
group by coalesce(d.member_key, t.member_key)
having count(d.member_key) <> 1 or count(t.member_key) <> 1
    or sum(case when d.country_code is distinct from t.target_country
                  or {mismatches} then 1 else 0 end) > 0
