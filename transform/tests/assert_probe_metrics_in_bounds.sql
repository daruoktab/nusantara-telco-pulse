-- Ensure active probe packet loss and latency percentiles obey physical bounds.
select *
from {{ ref('fct_network_probes') }}
where loss_pct < 0
   or loss_pct > 100
   or median_latency_ms < 0
   or p90_latency_ms < p10_latency_ms
