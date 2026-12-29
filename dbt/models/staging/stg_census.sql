select
    geoid,
    area_type,
    name,
    population,
    median_household_income,
    occupied_homes,
    renter_homes
from {{ source('raw', 'census_acs') }}
where acs_year = (select max(acs_year) from {{ source('raw', 'census_acs') }})
