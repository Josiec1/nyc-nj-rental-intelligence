-- How much land each area shares with each ZIP code.
-- An area is an NYC neighborhood (NTA) or an NJ municipality.
select
    tracts.nta_code as area_id,
    zips.zip_code,
    sum(zips.overlap_land_m2) as land_m2
from {{ source('raw', 'zip_areas') }} as zips
inner join {{ source('raw', 'nyc_tract_to_nta') }} as tracts on zips.geoid = tracts.geoid
where zips.area_type = 'nyc_tract'
group by tracts.nta_code, zips.zip_code

union all

-- The ZIP code file has the borders of 2020, so towns that merged since then are moved
select
    coalesce(merged.new_geoid, zips.geoid) as area_id,
    zips.zip_code,
    sum(zips.overlap_land_m2) as land_m2
from {{ source('raw', 'zip_areas') }} as zips
left join {{ ref('merged_towns') }} as merged on zips.geoid = merged.old_geoid
where zips.area_type = 'nj_municipality'
group by coalesce(merged.new_geoid, zips.geoid), zips.zip_code
