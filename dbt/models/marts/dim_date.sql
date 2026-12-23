with dates as (

    select distinct bucket_date as date_day
    from {{ ref('int_klines__buckets') }}

)

select
    date_day,
    year(date_day)                      as year,
    month(date_day)                     as month,
    day(date_day)                       as day,
    dayname(date_day)                   as weekday_name,
    dayofweekiso(date_day)              as weekday_number,
    dayofweekiso(date_day) in (6, 7)    as is_weekend

from dates