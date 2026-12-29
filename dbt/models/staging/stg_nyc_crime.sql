select
    nta_code,
    cast(month as date) as month,
    felonies,
    home_felonies,
    misdemeanors,
    violations
from {{ source('raw', 'crime_by_neighborhood') }}
