select state, count(*) as areas
from {{ ref('dim_area') }}
group by state
having (state = 'NY' and count(*) <> 262) or (state = 'NJ' and count(*) <> 564)
