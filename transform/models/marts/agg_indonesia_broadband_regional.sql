select
    quarter_date,
    region_group,
    network_type,
    count(*) as tile_count,
    sum(tests) as total_tests,
    sum(devices) as total_devices,
    round(sum(download_mbps * tests) / nullif(sum(tests), 0), 2) as weighted_download_mbps,
    round(sum(upload_mbps * tests) / nullif(sum(tests), 0), 2) as weighted_upload_mbps,
    round(sum(avg_lat_ms * tests) / nullif(sum(tests), 0), 2) as weighted_latency_ms,
    round(approx_quantiles(download_mbps, 100)[offset(50)], 2) as p50_download_mbps,
    round(approx_quantiles(download_mbps, 100)[offset(90)], 2) as p90_download_mbps
from {{ ref('fct_ookla_indonesia') }}
group by quarter_date, region_group, network_type
