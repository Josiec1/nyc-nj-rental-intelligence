-- What counts as an offense differs by state (see offense_type), so compare areas only
-- within one state. months_reported below 12 means an incomplete year.
select
    nta_code as area_id,
    cast(extract(year from month) as integer) as report_year,
    'NYC felonies' as offense_type,
    sum(felonies) as offenses,
    max(extract(month from month)) as months_reported
from {{ ref('stg_nyc_crime') }}
group by nta_code, cast(extract(year from month) as integer)

union all

select
    geoid as area_id,
    report_year,
    'NJ index offenses' as offense_type,
    offenses,
    months_reported
from {{ ref('stg_nj_crime') }}
