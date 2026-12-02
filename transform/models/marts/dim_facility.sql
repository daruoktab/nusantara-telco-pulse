select
    f.fac_id,
    any_value(f.fac_name) as fac_name,
    any_value(f.city) as city,
    any_value(f.country) as country,
    coalesce(any_value(f.country) = 'ID', false) as is_indonesia,
    count(distinct f.asn) as connected_operators
from {{ ref('stg_facilities') }} as f
inner join {{ ref('dim_operator') }} as d
    on f.asn = d.asn
group by f.fac_id
