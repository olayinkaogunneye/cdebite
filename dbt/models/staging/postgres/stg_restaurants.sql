-- Keep inactive restaurants so historical orders can still be matched.
with ranked_restaurants as (
    select
        restaurant_id,
        restaurant_name,
        cuisine_type,
        city,
        avg_prep_time_mins,
        is_active,
        updated_at,
        _source_system,
        _source_table,
        _batch_id,
        _ingested_at,
        _extraction_type,
        row_number() over (
            partition by restaurant_id
            order by updated_at desc nulls last,
                     _ingested_at desc nulls last,
                     _batch_id desc
        ) as version_rank
    from {{ source('postgres', 'restaurants') }}
)

select
    restaurant_id,
    restaurant_name,
    cuisine_type,
    city,
    avg_prep_time_mins,
    is_active,
    updated_at,
    _source_system,
    _source_table,
    _batch_id,
    _ingested_at,
    _extraction_type
from ranked_restaurants
where version_rank = 1
