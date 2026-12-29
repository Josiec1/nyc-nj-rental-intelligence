-- Every area has either a score or the reason why it has none, never both
select area_id, overall_score, not_scored_reason
from {{ ref('area_scores') }}
where (overall_score is null) = (not_scored_reason is null)
