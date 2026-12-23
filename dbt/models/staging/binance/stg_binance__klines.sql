with source as (

    select * from {{ source('binance', 'binance_klines') }}

),

renamed as (

    select
        {{ dbt_utils.generate_surrogate_key(['symbol', 'kline_interval', 'open_time']) }} as kline_id,
        symbol,
        kline_interval              as interval_code,
        open_time,
        close_time,
        open                        as open_price,
        high                        as high_price,
        low                         as low_price,
        close                       as close_price,
        volume                      as base_volume,
        quote_volume,
        trade_count,
        taker_buy_base_volume,
        taker_buy_quote_volume,
        _loaded_at

    from source

),

deduplicated as (

    select *
    from renamed
    qualify row_number() over (
        partition by symbol, interval_code, open_time
        order by _loaded_at desc
    ) = 1

)

select * from deduplicated