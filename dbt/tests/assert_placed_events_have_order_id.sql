select event_id
from {{ ref('stg_app_events') }}
where event_name = 'order_placed'
  and order_id is null
