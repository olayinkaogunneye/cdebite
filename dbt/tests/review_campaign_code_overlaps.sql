{{ config(severity='warn') }}

-- Flag possible conflicts for review. Actual redemption rules are still open.
select a.promo_code_key, a.campaign_promo_id as first_id, b.campaign_promo_id as second_id
from {{ ref('stg_marketing_campaigns_promos') }} as a
join {{ ref('stg_marketing_campaigns_promos') }} as b
    on a.promo_code_key = b.promo_code_key
    and a.campaign_promo_id < b.campaign_promo_id
    and a.start_date <= b.end_date
    and b.start_date <= a.end_date
    and (
        upper(a.target_city) = upper(b.target_city)
        or upper(a.target_city) = 'ALL'
        or upper(b.target_city) = 'ALL'
    )
