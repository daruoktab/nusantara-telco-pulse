select
    l.asn,
    l.ix_id,
    count(*) as port_count,
    round(sum(l.speed_gbps), 2) as total_speed_gbps,
    logical_or(l.is_rs_peer) as any_rs_peer
from {{ ref('stg_ix_links') }} as l
inner join {{ ref('dim_operator') }} as d
    on l.asn = d.asn
where l.operational = true
group by l.asn, l.ix_id
