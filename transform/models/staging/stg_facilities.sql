with latest_snapshot as (
    select max(snapshot_date) as max_snapshot_date
    from {{ source('raw', 'raw_peeringdb_facilities') }}
)

select
    f.asn,
    f.fac_id,
    f.fac_name,
    f.city,
    f.country,
    f.snapshot_date
from {{ source('raw', 'raw_peeringdb_facilities') }} as f
inner join latest_snapshot as s
    on f.snapshot_date = s.max_snapshot_date
qualify row_number() over (
    partition by f.asn, f.fac_id
    order by f.snapshot_date desc
) = 1
