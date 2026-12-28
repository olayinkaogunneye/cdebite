select shift_id, shift_start_ts, shift_end_ts
from {{ ref('stg_courier_shifts_incentives') }}
where shift_end_ts <= shift_start_ts
