select
    f.asn,
    f.fac_id,
    any_value(f.city) as city,
    any_value(f.country) as country
from {{ ref('stg_facilities') }} as f
inner join {{ ref('dim_operator') }} as d
    on f.asn = d.asn
group by f.asn, f.fac_id
