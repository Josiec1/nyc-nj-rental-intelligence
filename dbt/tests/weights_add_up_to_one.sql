select 1 as problem
where abs(
    {{ var('weight_affordability') }} + {{ var('weight_safety') }} + {{ var('weight_stability') }} - 1
) > 0.0001
