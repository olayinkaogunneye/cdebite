-- Each snapshot can contain several contract periods for the same restaurant.
with full_snapshots as (
    select
        nullif(trim(contract_id), '') as contract_id,
        nullif(trim(restaurant_id), '') as restaurant_id,
        commission_pct,
        effective_from,
        effective_to,
        _source_system,
        _source_table,
        _batch_id,
        _ingested_at,
        _extraction_type
    from {{ source('google_sheets', 'restaurant_commission_contracts') }}
    where _extraction_type = 'full'
),

latest_batch as (
    select _batch_id
    from full_snapshots
    group by _batch_id
    order by max(_ingested_at) desc, _batch_id desc
    limit 1
)

-- Preserve the source percentage and expose a multiplier for later calculations.
select
    contracts.*,
    contracts.commission_pct / 100.0 as commission_rate
from full_snapshots as contracts
join latest_batch as latest
    on contracts._batch_id = latest._batch_id
