-- NYC: felonies in the last 12 months. NJ: index offenses in the newest report year.
-- The two states count different things, so they are never compared with each other.
with nyc_window as (
    select {{ dbt.dateadd('month', -11, 'max(month)') }} as first_month
    from {{ ref('stg_nyc_crime') }}
),

nyc as (
    select
        crime.nta_code as area_id,
        sum(crime.felonies) as offenses,
        sum(crime.home_felonies) as home_offenses
    from {{ ref('stg_nyc_crime') }} as crime
    inner join nyc_window on crime.month >= nyc_window.first_month
    group by crime.nta_code
)

select
    areas.nta_code as area_id,
    coalesce(nyc.offenses, 0) as offenses,       -- every NYC complaint is in the data,
    coalesce(nyc.home_offenses, 0) as home_offenses,  -- so no rows means no felonies
    12 as months_reported,
    cast(null as integer) as thefts
from {{ source('raw', 'nyc_neighborhoods') }} as areas
left join nyc on areas.nta_code = nyc.area_id

union all

select
    geoid as area_id,
    offenses,
    cast(null as integer) as home_offenses,
    months_reported,
    thefts
from {{ ref('stg_nj_crime') }}
where report_year = (select max(report_year) from {{ ref('stg_nj_crime') }})
