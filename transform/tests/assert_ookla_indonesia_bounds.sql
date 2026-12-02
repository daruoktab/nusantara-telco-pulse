-- Ensure all Ookla Indonesia tiles fall within Indonesian geographic bounds and have positive speeds.
select *
from {{ ref('fct_ookla_indonesia') }}
where lat < -11.5
   or lat > 6.5
   or lon < 94.5
   or lon > 141.5
   or download_mbps <= 0
   or tests <= 0
