{{
    config(
        materialized='table',
        partition_by={'field': 'signal_date', 'data_type': 'date', 'granularity': 'day'},
        cluster_by=['operator_group', 'asn']
    )
}}

with id_baseline as (
    select
        signal_ts,
        team,
        loss_pct as id_loss_pct,
        median_latency_ms as id_median_latency_ms
    from {{ ref('stg_ioda_probes') }}
    where entity_type = 'country'
      and entity_code = 'ID'
)

select
    cast(p.entity_code as int64) as asn,
    d.operator_name,
    d.operator_group,
    d.is_ioh_group,
    p.signal_ts,
    p.signal_date,
    p.team,
    p.probe_count,
    p.loss_pct,
    p.probe_success_pct,
    p.min_latency_ms,
    p.p10_latency_ms,
    p.median_latency_ms,
    p.mean_latency_ms,
    p.p90_latency_ms,
    p.max_latency_ms,
    round(p.median_latency_ms - b.id_median_latency_ms, 2) as latency_vs_id_ms,
    round(p.loss_pct - b.id_loss_pct, 2) as loss_vs_id_pct
from {{ ref('stg_ioda_probes') }} as p
inner join {{ ref('dim_operator') }} as d
    on cast(p.entity_code as int64) = d.asn
left join id_baseline as b
    on p.signal_ts = b.signal_ts
   and p.team = b.team
where p.entity_type = 'asn'
