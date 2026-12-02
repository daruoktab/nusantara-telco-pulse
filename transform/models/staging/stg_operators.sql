with latest_peering as (
    select *
    from {{ source('raw', 'raw_peeringdb_networks') }}
    qualify row_number() over (partition by asn order by snapshot_date desc) = 1
),

latest_ripestat as (
    select *
    from {{ source('raw', 'raw_ripestat_routing') }}
    qualify row_number() over (partition by asn order by snapshot_date desc) = 1
)

select
    cat.asn,
    cat.operator_name,
    cat.operator_group,
    cat.is_ioh_group,
    cat.operator_type,
    pdb.peeringdb_id,
    pdb.name as peeringdb_name,
    pdb.website,
    pdb.info_traffic,
    coalesce(pdb.info_prefixes4, 0) as declared_v4_prefixes,
    coalesce(pdb.info_prefixes6, 0) as declared_v6_prefixes,
    coalesce(pdb.ix_count, 0) as peeringdb_ix_count,
    coalesce(pdb.fac_count, 0) as peeringdb_fac_count,
    pdb.policy_general as peering_policy,
    ripe.holder as ripe_holder,
    coalesce(ripe.announced, false) as is_bgp_announced,
    coalesce(ripe.v4_prefixes, 0) as observed_v4_prefixes,
    coalesce(ripe.v4_ips, 0) as observed_v4_ips,
    coalesce(ripe.v6_prefixes, 0) as observed_v6_prefixes,
    coalesce(ripe.v6_48s, 0) as observed_v6_48s,
    coalesce(ripe.v4_ris_peers_seeing, 0) as v4_ris_peers_seeing,
    coalesce(ripe.v4_ris_peers_total, 0) as v4_ris_peers_total,
    coalesce(ripe.v6_ris_peers_seeing, 0) as v6_ris_peers_seeing,
    coalesce(ripe.v6_ris_peers_total, 0) as v6_ris_peers_total,
    coalesce(ripe.observed_neighbours, 0) as observed_neighbours,
    greatest(
        coalesce(pdb.snapshot_date, date '1970-01-01'),
        coalesce(ripe.snapshot_date, date '1970-01-01')
    ) as snapshot_date
from {{ source('raw', 'raw_operator_catalog') }} as cat
left join latest_peering as pdb
    on cat.asn = pdb.asn
left join latest_ripestat as ripe
    on cat.asn = ripe.asn
