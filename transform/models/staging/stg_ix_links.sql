with latest_snapshot as (
    select max(snapshot_date) as max_snapshot_date
    from {{ source('raw', 'raw_peeringdb_ix_links') }}
)

select
    l.asn,
    l.ix_id,
    l.ix_name,
    cast(l.speed_mbps as int64) as speed_mbps,
    round(cast(l.speed_mbps as float64) / 1000.0, 3) as speed_gbps,
    l.ipaddr4,
    l.ipaddr6,
    l.is_rs_peer,
    l.operational,
    l.snapshot_date
from {{ source('raw', 'raw_peeringdb_ix_links') }} as l
inner join latest_snapshot as s
    on l.snapshot_date = s.max_snapshot_date
qualify row_number() over (
    partition by l.asn, l.ix_id, coalesce(l.ipaddr4, ''), coalesce(l.ipaddr6, '')
    order by l.snapshot_date desc
) = 1
