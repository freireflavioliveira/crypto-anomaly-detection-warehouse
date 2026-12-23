with metrics as (

    select * from {{ ref('int_metrics__long') }}

),

bands as (

    select * from {{ ref('fct_metric_bands') }}

)

select
    m.symbol,
    m.metric_name,
    m.bucket_start,
    m.bucket_date,
    m.time_of_day,
    hour(m.bucket_start)    as hour,
    minute(m.bucket_start)  as minute,
    m.metric_value,

    case
        when b.is_complete_baseline is null
          or not b.is_complete_baseline          then 'no_baseline'
        when m.metric_value > b.upper_critical   then 'critical_above'
        when m.metric_value < b.lower_critical   then 'critical_below'
        when m.metric_value > b.upper_attention  then 'attention_above'
        when m.metric_value < b.lower_attention  then 'attention_below'
        else 'normal'
    end as status

from metrics as m
left join bands as b
    on  b.symbol      = m.symbol
    and b.metric_name = m.metric_name
    and b.bucket_date = m.bucket_date
    and b.time_of_day = m.time_of_day