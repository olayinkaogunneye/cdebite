-- Missing estimates are allowed. A supplied estimate must be positive.
select
    restaurant_id,
    avg_prep_time_mins
from {{ ref('stg_restaurants') }}
where avg_prep_time_mins is not null
  and avg_prep_time_mins <= 0
