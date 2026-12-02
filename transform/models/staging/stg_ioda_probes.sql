select
    entity_type,
    entity_code,
    signal_ts,
    signal_date,
    team,
    cast(probe_count as int64) as probe_count,
    cast(loss_pct as float64) as loss_pct,
    round(100.0 - cast(loss_pct as float64), 2) as probe_success_pct,
    cast(min_latency_ms as float64) as min_latency_ms,
    cast(p10_latency_ms as float64) as p10_latency_ms,
    cast(median_latency_ms as float64) as median_latency_ms,
    cast(mean_latency_ms as float64) as mean_latency_ms,
    cast(p90_latency_ms as float64) as p90_latency_ms,
    cast(max_latency_ms as float64) as max_latency_ms
from {{ source('raw', 'raw_ioda_probes') }}
qualify row_number() over (
    partition by entity_type, entity_code, signal_ts, team
    order by signal_date desc
) = 1
