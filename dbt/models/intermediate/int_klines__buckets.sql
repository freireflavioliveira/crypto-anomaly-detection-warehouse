with klines as (

    select * from {{ ref('stg_binance__klines') }}

),

aggregated as (

    select
        symbol,
        time_slice(open_time, {{ var('bucket_minutes') }}, 'MINUTE') as bucket_start,
        count(*)                            as minutes_in_bucket,
        sum(trade_count)                    as trade_count,
        sum(quote_volume)                   as quote_volume,
        max_by(close_price, open_time)      as close_price

    from klines
    group by 1, 2

)

select
    symbol,
    bucket_start,
    to_date(bucket_start)                   as bucket_date,
    to_char(bucket_start, 'HH24:MI')        as time_of_day,
    minutes_in_bucket,
    trade_count,
    quote_volume,
    close_price,
    close_price
        / lag(close_price) over (partition by symbol order by bucket_start)
        - 1                                 as bucket_return

from aggregated