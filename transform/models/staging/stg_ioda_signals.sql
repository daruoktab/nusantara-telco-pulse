select
    entity_type,
    entity_code,
    datasource,
    signal_ts,
    signal_date,
    cast(value as float64) as signal_value
from {{ source('raw', 'raw_ioda_signals') }}
qualify row_number() over (
    partition by entity_type, entity_code, datasource, signal_ts
    order by signal_date desc
) = 1
