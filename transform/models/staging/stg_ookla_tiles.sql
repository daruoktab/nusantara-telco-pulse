select
    quarter_date,
    network_type,
    quadkey,
    cast(lat as float64) as lat,
    cast(lon as float64) as lon,
    region_group,
    nearest_city,
    cast(avg_d_kbps as int64) as avg_d_kbps,
    cast(avg_u_kbps as int64) as avg_u_kbps,
    round(cast(avg_d_kbps as float64) / 1000.0, 3) as download_mbps,
    round(cast(avg_u_kbps as float64) / 1000.0, 3) as upload_mbps,
    cast(avg_lat_ms as int64) as avg_lat_ms,
    cast(avg_lat_down_ms as int64) as avg_lat_down_ms,
    cast(avg_lat_up_ms as int64) as avg_lat_up_ms,
    cast(tests as int64) as tests,
    cast(devices as int64) as devices
from {{ source('raw', 'raw_ookla_tiles') }}
qualify row_number() over (
    partition by quarter_date, network_type, quadkey
    order by tests desc
) = 1
