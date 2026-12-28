-- An earlier long shift may still be open after a shorter one ends.
with shift_history as (
    select
        shift_id,
        courier_id,
        shift_start_ts,
        max(shift_end_ts) over (
            partition by courier_id
            order by shift_start_ts, shift_end_ts, shift_id
            rows between unbounded preceding and 1 preceding
        ) as latest_prior_end
    from {{ ref('stg_courier_shifts_incentives') }}
    where courier_id is not null and shift_end_ts > shift_start_ts
)

-- A shift may start exactly when the previous one ends.
select shift_id, courier_id, shift_start_ts, latest_prior_end
from shift_history
where shift_start_ts < latest_prior_end
