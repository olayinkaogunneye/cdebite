select ping_id
from {{ ref('stg_driver_gps_pings') }}
where heading_deg < 0 or heading_deg >= 360
   or speed_kmh < 0 or accuracy_m < 0
   or battery_pct not between 0 and 100
   or not location_in_range
   or received_at < ping_timestamp
   or (courier_status in ('delivering', 'delivered') and order_id is null)
