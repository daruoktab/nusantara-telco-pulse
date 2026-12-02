-- Ensure daily KPI aggregation preserves exact ASN count per day relative to fct_network_probes.
with raw_days as (
    select signal_date, count(distinct asn) as fct_asns
    from {{ ref('fct_network_probes') }}
    group by signal_date
),
agg_days as (
    select signal_date, count(distinct asn) as agg_asns
    from {{ ref('agg_operator_daily_kpi') }}
    group by signal_date
)
select
    r.signal_date,
    r.fct_asns,
    a.agg_asns
from raw_days as r
left join agg_days as a
    on r.signal_date = a.signal_date
where coalesce(a.agg_asns, -1) != r.fct_asns
