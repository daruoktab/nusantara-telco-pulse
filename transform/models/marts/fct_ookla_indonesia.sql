{{
    config(
        materialized='table',
        partition_by={'field': 'quarter_date', 'data_type': 'date', 'granularity': 'day'},
        cluster_by=['network_type', 'region_group']
    )
}}

select
    quarter_date,
    network_type,
    quadkey,
    lat,
    lon,
    region_group,
    nearest_city,
    download_mbps,
    upload_mbps,
    avg_lat_ms,
    avg_lat_down_ms,
    avg_lat_up_ms,
    tests,
    devices
from {{ ref('stg_ookla_tiles') }}
