{{
    config(
        materialized='table',
        partition_by={'field': 'signal_date', 'data_type': 'date', 'granularity': 'day'},
        cluster_by=['operator_group', 'asn']
    )
}}

with probe_daily as (
    select
        signal_date,
        asn,
        operator_name,
        operator_group,
        is_ioh_group,
        count(*) as probe_intervals,
        round(avg(median_latency_ms), 2) as avg_median_latency_ms,
        round(avg(p90_latency_ms), 2) as avg_p90_latency_ms,
        round(avg(loss_pct), 2) as avg_loss_pct,
        round(max(loss_pct), 2) as max_loss_pct,
        round(avg(latency_vs_id_ms), 2) as avg_latency_vs_id_ms
    from {{ ref('fct_network_probes') }}
    group by signal_date, asn, operator_name, operator_group, is_ioh_group
),

bgp_daily as (
    select
        signal_date,
        asn,
        round(avg(case when datasource = 'bgp' then signal_value end), 2) as avg_bgp_prefixes,
        min(case when datasource = 'bgp' then signal_value end) as min_bgp_prefixes,
        round(avg(case when datasource = 'ping-slash24' then signal_value end), 2) as avg_active_slash24s
    from {{ ref('fct_bgp_signals') }}
    group by signal_date, asn
)

select
    p.signal_date,
    p.asn,
    p.operator_name,
    p.operator_group,
    p.is_ioh_group,
    p.probe_intervals,
    p.avg_median_latency_ms,
    p.avg_p90_latency_ms,
    p.avg_loss_pct,
    p.max_loss_pct,
    p.avg_latency_vs_id_ms,
    b.avg_bgp_prefixes,
    b.min_bgp_prefixes,
    b.avg_active_slash24s,
    dense_rank() over (partition by p.signal_date order by p.avg_median_latency_ms asc) as latency_rank_daily,
    dense_rank() over (partition by p.signal_date order by p.avg_loss_pct asc) as loss_rank_daily
from probe_daily as p
left join bgp_daily as b
    on p.signal_date = b.signal_date
   and p.asn = b.asn
