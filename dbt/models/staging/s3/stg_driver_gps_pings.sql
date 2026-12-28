-- Keep the earliest receipt of each observation across all daily files.
with ranked_pings as (
    select
        nullif(trim(ping_id), '') as ping_id,
        nullif(trim(courier_id), '') as courier_id,
        nullif(trim(order_id), '') as order_id,
        ping_timestamp,
        received_at,
        speed_kmh,
        case when heading_deg = 360 then 0 else heading_deg end as heading_deg,
        accuracy_m,
        nullif(trim(courier_status), '') as courier_status,
        battery_pct,
        {% if target.name == 'prod' %}
        coalesce(
            latitude between -90 and 90 and longitude between -180 and 180,
            false
        ) as location_in_range,
        {% else %}
        location_in_range,
        {% endif %}
        _source_system,
        _source_table,
        _batch_id,
        _ingested_at,
        _extraction_type,
        row_number() over (
            partition by nullif(trim(ping_id), '')
            order by received_at asc nulls last, _ingested_at asc nulls last, _batch_id
        ) as receipt_rank
    from {{ source('s3', 'driver_gps_pings') }}
)

select
    ping_id, courier_id, order_id, ping_timestamp, received_at,
    speed_kmh, heading_deg, accuracy_m, courier_status, battery_pct,
    location_in_range, _source_system, _source_table, _batch_id,
    _ingested_at, _extraction_type
from ranked_pings
where receipt_rank = 1 or ping_id is null
