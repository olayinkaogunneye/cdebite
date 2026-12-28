{{ config(severity='warn') }}

-- Find the furthest end date already covered for this restaurant.
-- Looking back across all earlier rows also handles nested contracts.
with periods as (
    select
        restaurant_id,
        contract_id,
        effective_from,
        effective_to,
        max(effective_to) over (
            partition by restaurant_id
            order by effective_from, effective_to, contract_id
            rows between unbounded preceding and 1 preceding
        ) as prior_end
    from {{ ref('stg_restaurant_commission_contracts') }}
    where effective_from <= effective_to
)

select restaurant_id, contract_id, prior_end, effective_from, effective_to
from periods
-- Starting the next day is continuous. A longer break needs review.
where datediff('day', prior_end, effective_from) > 1
