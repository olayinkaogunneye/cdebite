-- A contract can start and end on the same day.
select contract_id, restaurant_id, effective_from, effective_to
from {{ ref('stg_restaurant_commission_contracts') }}
where effective_to < effective_from
