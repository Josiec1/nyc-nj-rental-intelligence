-- A score from 0 to 100 for each area, higher is better for a renter.
-- Each part is a percentile rank: the share of areas that do worse. A rank limits the
-- effect of extreme values, such as the rents of a few luxury areas.
with facts as (
    select
        area.area_id,
        area.area_name,
        area.county_or_borough,
        area.state,
        area.population,
        rent.rent,
        rent.rent_growth_12m,
        1000.0 * crime.offenses / nullif(area.population, 0) as offenses_per_1000,
        1000.0 * crime.home_offenses / nullif(area.population, 0) as home_offenses_per_1000,
        case
            when not area.is_residential then 'Not a residential area'
            when area.population < {{ var('min_population') }} then 'Too few residents'
            when crime.area_id is null then 'No police department of its own'
            when crime.months_reported < 12 then 'Police reported less than 12 months'
            -- Matawan, NJ reported 0 thefts for two years, which no town of its size does
            when crime.thefts = 0 then 'Police report looks incomplete'
            when coalesce(rent.rent_coverage, 0) < {{ var('min_rent_coverage') }}
                then 'Not enough rent data'
            when coalesce(rent.growth_coverage, 0) < {{ var('min_rent_coverage') }}
                then 'Not enough rent data from 12 months ago'
        end as not_scored_reason
    from {{ ref('dim_area') }} as area
    left join {{ ref('int_area_rent') }} as rent on area.area_id = rent.area_id
    left join {{ ref('int_area_crime') }} as crime on area.area_id = crime.area_id
),

ranks as (
    select
        area_id,
        percent_rank() over (order by rent desc) as affordability,
        percent_rank() over (order by rent_growth_12m desc) as stability,
        percent_rank() over (partition by state order by offenses_per_1000 desc) as all_crime,
        percent_rank() over (partition by state order by home_offenses_per_1000 desc) as home_crime
    from facts
    where not_scored_reason is null
),

parts as (
    select
        ranks.area_id,
        100 * ranks.affordability as affordability_score,
        100 * ranks.stability as stability_score,
        -- NYC: half all felonies, half those inside homes. NJ has only the total.
        100 * case
            when facts.state = 'NY' then (ranks.all_crime + ranks.home_crime) / 2
            else ranks.all_crime
        end as safety_score
    from ranks
    inner join facts on ranks.area_id = facts.area_id
),

scored as (
    select
        *,
        {{ var('weight_affordability') }} * affordability_score
        + {{ var('weight_safety') }} * safety_score
        + {{ var('weight_stability') }} * stability_score as overall_score
    from parts
)

select
    facts.area_id,
    facts.area_name,
    facts.county_or_borough,
    facts.state,
    facts.population,
    round(facts.rent) as rent,
    round(100 * facts.rent_growth_12m, 1) as rent_growth_12m_percent,
    round(facts.offenses_per_1000, 1) as offenses_per_1000,
    round(facts.home_offenses_per_1000, 1) as home_offenses_per_1000,
    round(scored.affordability_score, 1) as affordability_score,
    round(scored.safety_score, 1) as safety_score,
    round(scored.stability_score, 1) as stability_score,
    round(scored.overall_score, 1) as overall_score,
    case
        when scored.area_id is not null
            then rank() over (order by scored.overall_score desc nulls last)
    end as overall_rank,
    facts.not_scored_reason
from facts
left join scored on facts.area_id = scored.area_id
