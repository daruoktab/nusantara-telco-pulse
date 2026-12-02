with telemetry_window as (
    select
        asn,
        count(distinct signal_date) as days_observed,
        round(avg(avg_median_latency_ms), 2) as avg_7d_median_latency_ms,
        round(avg(avg_p90_latency_ms), 2) as avg_7d_p90_latency_ms,
        round(avg(avg_loss_pct), 2) as avg_7d_loss_pct,
        round(avg(avg_latency_vs_id_ms), 2) as avg_7d_latency_vs_id_ms,
        round(avg(avg_bgp_prefixes), 2) as avg_7d_bgp_prefixes
    from {{ ref('agg_operator_daily_kpi') }}
    group by asn
)

select
    d.asn,
    d.operator_name,
    d.operator_group,
    d.is_ioh_group,
    d.operator_type,
    d.info_traffic,
    d.peeringdb_ix_count,
    d.peeringdb_fac_count,
    d.total_ix_capacity_gbps,
    d.observed_v4_prefixes,
    d.observed_v4_ips,
    d.observed_v6_prefixes,
    d.v4_ris_visibility_pct,
    t.days_observed,
    t.avg_7d_median_latency_ms,
    t.avg_7d_p90_latency_ms,
    t.avg_7d_loss_pct,
    t.avg_7d_latency_vs_id_ms,
    t.avg_7d_bgp_prefixes,
    dense_rank() over (order by t.avg_7d_median_latency_ms asc) as latency_rank,
    dense_rank() over (order by t.avg_7d_loss_pct asc) as loss_rank
from {{ ref('dim_operator') }} as d
left join telemetry_window as t
    on d.asn = t.asn
