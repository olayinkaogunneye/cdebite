-- Ignore receipt time and pipeline metadata. PROD can also compare exact locations.
with observations as (
    select distinct
        trim(ping_id) as ping_id,
        courier_id, order_id, ping_timestamp, speed_kmh, heading_deg,
        accuracy_m, courier_status, battery_pct,
        {% if target.name == 'prod' %}
        latitude, longitude
        {% else %}
        location_in_range
        {% endif %}
    from {{ source('s3', 'driver_gps_pings') }}
)
select ping_id
from observations
group by ping_id
having count(*) > 1
