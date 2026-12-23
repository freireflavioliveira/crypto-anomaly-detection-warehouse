-- Limits must always be ordered: lower_critical <= lower_attention <= upper_attention <= upper_critical.
-- Returns the rows that break this rule; zero rows means the test passes.
select *
from {{ ref('fct_metric_bands') }}
where is_complete_baseline
  and not (
        lower_critical  <= lower_attention
    and lower_attention <= upper_attention
    and upper_attention <= upper_critical
  )