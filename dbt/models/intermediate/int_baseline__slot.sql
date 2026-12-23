{{ config(materialized='table') }}

with metrics as (

    select * from {{ ref('int_metrics__long') }}

),

history as (

    select
        cur.symbol,
        cur.metric_name,
        cur.bucket_date,
        cur.time_of_day,
        hist.metric_value as hist_value

    from metrics as cur
    inner join metrics as hist
        on  hist.symbol      = cur.symbol
        and hist.metric_name = cur.metric_name
        and hist.time_of_day = cur.time_of_day
        and hist.bucket_date between dateadd(day, -{{ var('lookback_days') }}, cur.bucket_date)
                                 and dateadd(day, -1, cur.bucket_date)

)

select
    symbol,
    metric_name,
    bucket_date,
    time_of_day,
    count(*)                                                  as baseline_days,
    percentile_cont(0.25) within group (order by hist_value)  as q1,
    percentile_cont(0.50) within group (order by hist_value)  as median,
    percentile_cont(0.75) within group (order by hist_value)  as q3

from history
group by 1, 2, 3, 4