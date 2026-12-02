{{
    config(
        materialized='table',
        partition_by={'field': 'signal_date', 'data_type': 'date', 'granularity': 'day'},
        cluster_by=['operator_group', 'datasource']
    )
}}

select
    cast(s.entity_code as int64) as asn,
    d.operator_name,
    d.operator_group,
    d.is_ioh_group,
    s.datasource,
    s.signal_ts,
    s.signal_date,
    s.signal_value
from {{ ref('stg_ioda_signals') }} as s
inner join {{ ref('dim_operator') }} as d
    on cast(s.entity_code as int64) = d.asn
where s.entity_type = 'asn'
