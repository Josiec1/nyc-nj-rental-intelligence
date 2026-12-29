-- One row per area: 262 NYC neighborhoods and 564 NJ municipalities.
with nyc_people as (
    select
        tracts.nta_code,
        sum(census.population) as population,
        sum(census.occupied_homes) as occupied_homes,
        sum(census.renter_homes) as renter_homes,
        -- A median cannot be added up from tracts. The average of the tract medians,
        -- weighted by homes, is an estimate.
        sum(census.median_household_income * census.occupied_homes)
            / nullif(
                sum(case when census.median_household_income is not null then census.occupied_homes end), 0
            ) as household_income_estimate
    from {{ ref('stg_census') }} as census
    inner join {{ source('raw', 'nyc_tract_to_nta') }} as tracts on census.geoid = tracts.geoid
    group by tracts.nta_code
)

select
    areas.nta_code as area_id,
    areas.nta_name as area_name,
    areas.borough as county_or_borough,
    'NY' as state,
    areas.is_residential,
    coalesce(nyc_people.population, 0) as population,
    nyc_people.household_income_estimate,
    nyc_people.renter_homes / nullif(nyc_people.occupied_homes, 0) as renter_share
from {{ source('raw', 'nyc_neighborhoods') }} as areas
left join nyc_people on areas.nta_code = nyc_people.nta_code

union all

select
    geoid as area_id,
    trim(split_part(name, ',', 1)) as area_name,
    trim(split_part(name, ',', 2)) as county_or_borough,
    'NJ' as state,
    true as is_residential,
    population,
    median_household_income as household_income_estimate,
    renter_homes / nullif(occupied_homes, 0) as renter_share
from {{ ref('stg_census') }}
where area_type = 'nj_municipality'
