select
    l.ix_id,
    any_value(l.ix_name) as ix_name,
    count(distinct l.asn) as connected_operators,
    round(sum(l.speed_gbps), 2) as total_capacity_gbps
from {{ ref('stg_ix_links') }} as l
inner join {{ ref('dim_operator') }} as d
    on l.asn = d.asn
where l.operational = true
group by l.ix_id
