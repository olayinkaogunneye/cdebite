-- Keep each shift as recorded, including its original city and vehicle type.
with full_snapshots as (
    select
        nullif(trim(shift_id), '') as shift_id,
        nullif(trim(courier_id), '') as courier_id,
        nullif(trim(city), '') as city,
        nullif(trim(vehicle_type), '') as vehicle_type,
        shift_start_ts,
        shift_end_ts,
        base_hourly_rate,
        peak_bonus_per_order,
        _source_system,
        _source_table,
        _batch_id,
        _ingested_at,
        _extraction_type
    from {{ source('google_sheets', 'courier_shifts_incentives') }}
    where _extraction_type = 'full'
),

latest_batch as (
    select _batch_id
    from full_snapshots
    group by _batch_id
    order by max(_ingested_at) desc, _batch_id desc
    limit 1
)

select shifts.*
from full_snapshots as shifts
join latest_batch as latest
    on shifts._batch_id = latest._batch_id
