-- Select the whole snapshot so couriers absent from it stay out.
with full_snapshots as (
    select
        nullif(trim(courier_id), '') as courier_id,
        nullif(trim(city), '') as city,
        nullif(trim(vehicle_type), '') as vehicle_type,
        created_at,
        _source_system,
        _source_table,
        _batch_id,
        _ingested_at,
        _extraction_type
    from {{ source('postgres', 'couriers') }}
    where _extraction_type = 'full'
),

latest_batch as (
    select _batch_id
    from full_snapshots
    group by _batch_id
    order by max(_ingested_at) desc, _batch_id desc
    limit 1
)

select couriers.*
from full_snapshots as couriers
join latest_batch as latest
    on couriers._batch_id = latest._batch_id
