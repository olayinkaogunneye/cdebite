-- Check the conversion and the working range of 0% through 100%.
select contract_id, commission_pct, commission_rate
from {{ ref('stg_restaurant_commission_contracts') }}
where commission_pct is null
   or commission_rate < 0
   or commission_rate > 1
   or commission_rate <> commission_pct / 100.0
