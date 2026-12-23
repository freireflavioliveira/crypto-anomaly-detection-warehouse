with buckets as (

    select * from {{ ref('int_klines__buckets') }}

)

select symbol, bucket_start, bucket_date, time_of_day,
       'trade_count' as metric_name, trade_count::float as metric_value
from buckets

union all

select symbol, bucket_start, bucket_date, time_of_day,
       'quote_volume', quote_volume::float
from buckets

union all

select symbol, bucket_start, bucket_date, time_of_day,
       'bucket_return', bucket_return::float
from buckets
where bucket_return is not null