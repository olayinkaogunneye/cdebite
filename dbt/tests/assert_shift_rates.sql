select shift_id, base_hourly_rate, peak_bonus_per_order
from {{ ref('stg_courier_shifts_incentives') }}
where base_hourly_rate < 0 or peak_bonus_per_order < 0
