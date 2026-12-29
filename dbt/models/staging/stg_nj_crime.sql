select
    geoid,
    report_year,
    total as offenses,
    larceny as thefts,
    months_reported
from {{ source('raw', 'nj_crime') }}
