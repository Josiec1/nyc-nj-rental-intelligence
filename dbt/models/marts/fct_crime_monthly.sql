-- NYC complaints per neighborhood and month. NJ publishes only yearly totals: see
-- fct_crime_yearly.
select
    nta_code as area_id,
    month,
    felonies,
    home_felonies,
    misdemeanors,
    violations
from {{ ref('stg_nyc_crime') }}
