-- The newest rent of each area, and how much it changed in 12 months.
-- The change uses only ZIP codes with both values: otherwise a ZIP code that enters the
-- data would look like a change in rent.
with latest as (
    select max(month) as month from {{ ref('stg_rent') }}
),

zip_rent as (
    select
        current_rent.zip_code,
        current_rent.rent_index as rent,
        old_rent.rent_index as rent_year_ago
    from {{ ref('stg_rent') }} as current_rent
    inner join latest on current_rent.month = latest.month
    left join {{ ref('stg_rent') }} as old_rent
        on current_rent.zip_code = old_rent.zip_code
        and old_rent.month = last_day({{ dbt.dateadd('month', -12, 'latest.month') }})
)

select
    area.area_id,
    sum(zip_rent.rent * area.land_m2)
        / nullif(sum(case when zip_rent.rent is not null then area.land_m2 end), 0) as rent,
    sum(case when zip_rent.rent_year_ago is not null then zip_rent.rent * area.land_m2 end)
        / nullif(sum(zip_rent.rent_year_ago * area.land_m2), 0) - 1 as rent_growth_12m,
    coalesce(sum(case when zip_rent.rent is not null then area.land_m2 end), 0)
        / sum(area.land_m2) as rent_coverage,
    -- Without this, a town could get its growth from a small piece of the ZIP code next door
    coalesce(sum(case when zip_rent.rent_year_ago is not null then area.land_m2 end), 0)
        / sum(area.land_m2) as growth_coverage
from {{ ref('int_area_zips') }} as area
left join zip_rent on area.zip_code = zip_rent.zip_code
group by area.area_id
