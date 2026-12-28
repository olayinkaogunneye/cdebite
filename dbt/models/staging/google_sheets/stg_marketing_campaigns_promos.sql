with full_snapshots as (
    select
        nullif(trim(campaign_promo_id), '') as campaign_promo_id,
        campaign_name,
        promo_code,
        nullif(upper(trim(promo_code)), '') as promo_code_key,
        nullif(lower(trim(discount_type)), '') as discount_type,
        discount_value,
        min_order_subtotal,
        start_date,
        end_date,
        nullif(trim(target_city), '') as target_city,
        _source_system,
        _source_table,
        _batch_id,
        _ingested_at,
        _extraction_type
    from {{ source('google_sheets', 'marketing_campaigns_promos') }}
    where _extraction_type = 'full'
),

latest_batch as (
    select _batch_id
    from full_snapshots
    group by _batch_id
    order by max(_ingested_at) desc, _batch_id desc
    limit 1
)

-- Use the recorded discount type and value. The code is a label.
select
    campaigns.*,
    case when discount_type = 'percentage'
         then discount_value * 0.01 end as discount_rate,
    case when discount_type = 'fixed_amount'
         then discount_value end as fixed_discount_amount
from full_snapshots as campaigns
join latest_batch as latest
    on campaigns._batch_id = latest._batch_id
