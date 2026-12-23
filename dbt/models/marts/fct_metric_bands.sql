with baseline as (

    -- Quartiles already smoothed along the time of day (see int_baseline__smoothed)
    select * from {{ ref('int_baseline__smoothed') }}

),

floors as (

    {% for metric, floor in var('metric_floors').items() %}
    select
        '{{ metric }}'           as metric_name,
        {{ floor.attention }}    as floor_attention,
        {{ floor.critical }}     as floor_critical
    {% if not loop.last %}union all{% endif %}
    {% endfor %}

)

select
    b.symbol,
    b.metric_name,
    b.bucket_date,
    b.time_of_day,
    b.smoothing_method,
    b.baseline_days,
    b.baseline_days >= {{ var('lookback_days') }} as is_complete_baseline,
    b.q1,
    b.median,
    b.q3,
    b.q3 - b.q1 as iqr,

    greatest(
        b.q1 - {{ var('k_critical') }} * (b.q3 - b.q1),
        coalesce(f.floor_critical, b.q1 - {{ var('k_critical') }} * (b.q3 - b.q1))
    ) as lower_critical,

    greatest(
        b.q1 - {{ var('k_attention') }} * (b.q3 - b.q1),
        coalesce(f.floor_attention, b.q1 - {{ var('k_attention') }} * (b.q3 - b.q1))
    ) as lower_attention,

    b.q3 + {{ var('k_attention') }} * (b.q3 - b.q1) as upper_attention,
    b.q3 + {{ var('k_critical') }}  * (b.q3 - b.q1) as upper_critical

from baseline as b
left join floors as f
    on f.metric_name = b.metric_name
