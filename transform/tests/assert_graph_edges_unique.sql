-- Ensure Property Graph edge tables have strictly unique composite keys.
with dup_ixp as (
    select asn, ix_id, count(*) as cnt
    from {{ ref('edge_operator_ixp') }}
    group by asn, ix_id
    having count(*) > 1
),
dup_fac as (
    select asn, fac_id, count(*) as cnt
    from {{ ref('edge_operator_facility') }}
    group by asn, fac_id
    having count(*) > 1
)
select 'ixp' as edge_type, asn, ix_id as target_id, cnt from dup_ixp
union all
select 'facility' as edge_type, asn, fac_id as target_id, cnt from dup_fac
