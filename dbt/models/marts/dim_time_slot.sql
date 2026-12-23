{% set slots_per_day = 1440 // var('bucket_minutes') %}

with slots as (

    select row_number() over (order by seq4()) - 1 as slot_index
    from table(generator(rowcount => {{ slots_per_day }}))

)

select
    slot_index,
    lpad(floor(slot_index * {{ var('bucket_minutes') }} / 60)::string, 2, '0')
        || ':' ||
    lpad(mod(slot_index * {{ var('bucket_minutes') }}, 60)::string, 2, '0')   as time_of_day,
    floor(slot_index * {{ var('bucket_minutes') }} / 60)                       as hour,
    mod(slot_index * {{ var('bucket_minutes') }}, 60)                          as minute

from slots