-- Rent per area and month. ZIP codes are weighted by the land they share with the area.
with area_land as (
    select area_id, sum(land_m2) as land_m2
    from {{ ref('int_area_zips') }}
    group by area_id
)

select
    zips.area_id,
    rent.month,
    sum(rent.rent_index * zips.land_m2) / sum(zips.land_m2) as rent_index,
    sum(zips.land_m2) / max(area_land.land_m2) as rent_coverage
from {{ ref('int_area_zips') }} as zips
inner join {{ ref('stg_rent') }} as rent on zips.zip_code = rent.zip_code
inner join area_land on zips.area_id = area_land.area_id
group by zips.area_id, rent.month
