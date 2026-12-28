select campaign_promo_id, discount_type, discount_value, min_order_subtotal
from {{ ref('stg_marketing_campaigns_promos') }}
where min_order_subtotal < 0
   or discount_value < 0
   or (discount_type = 'percentage' and (
       discount_value > 100 or discount_rate is null
       or discount_rate <> discount_value * 0.01
       or fixed_discount_amount is not null
   ))
   or (discount_type = 'fixed_amount' and (
       fixed_discount_amount is null or fixed_discount_amount <> discount_value
       or discount_rate is not null
   ))
