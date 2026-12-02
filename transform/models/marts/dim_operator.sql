with ix_agg as (
    select
        asn,
        count(*) as active_ix_links,
        count(distinct ix_id) as distinct_ix_count,
        round(sum(case when operational then speed_gbps else 0.0 end), 2) as total_ix_capacity_gbps
    from {{ ref('stg_ix_links') }}
    group by asn
)

select
    op.asn,
    op.operator_name,
    op.operator_group,
    op.is_ioh_group,
    op.operator_type,
    op.peeringdb_id,
    op.peeringdb_name,
    op.website,
    op.info_traffic,
    op.peering_policy,
    op.peeringdb_ix_count,
    op.peeringdb_fac_count,
    coalesce(ix.active_ix_links, 0) as active_ix_links,
    coalesce(ix.distinct_ix_count, 0) as distinct_ix_count,
    coalesce(ix.total_ix_capacity_gbps, 0.0) as total_ix_capacity_gbps,
    op.is_bgp_announced,
    op.observed_v4_prefixes,
    op.observed_v4_ips,
    op.observed_v6_prefixes,
    op.observed_v6_48s,
    round(
        100.0 * op.v4_ris_peers_seeing / nullif(op.v4_ris_peers_total, 0),
        2
    ) as v4_ris_visibility_pct,
    round(
        100.0 * op.v6_ris_peers_seeing / nullif(op.v6_ris_peers_total, 0),
        2
    ) as v6_ris_visibility_pct,
    op.observed_neighbours,
    op.snapshot_date
from {{ ref('stg_operators') }} as op
left join ix_agg as ix
    on op.asn = ix.asn
