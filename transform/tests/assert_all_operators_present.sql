-- Ensure all 6 major Indonesian Telco ASNs exist in dim_operator and competitive benchmark.
with expected as (
    select 6 as expected_count
)
select
    (select count(*) from {{ ref('dim_operator') }}) as dim_count,
    (select count(*) from {{ ref('mart_ioh_competitive_benchmark') }}) as mart_count
from expected
where (select count(*) from {{ ref('dim_operator') }}) != expected_count
   or (select count(*) from {{ ref('mart_ioh_competitive_benchmark') }}) != expected_count
