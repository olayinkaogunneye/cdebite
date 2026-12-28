-- Each file covers a day. Keep events across all batches.
select
    nullif(trim(event_id), '') as event_id,
    nullif(trim(session_id), '') as session_id,
    nullif(trim(user_id), '') as user_id,
    nullif(trim(order_id), '') as order_id,
    nullif(trim(restaurant_id), '') as restaurant_id,
    nullif(trim(event_name), '') as event_name,
    event_timestamp,
    ingested_at as source_ingested_at,
    promo_code,
    upper(nullif(trim(promo_code), '')) as promo_code_key,
    device_platform,
    app_version,
    city,
    _source_system,
    _source_table,
    _batch_id,
    _ingested_at,
    _extraction_type
from {{ source('s3', 'app_events') }}
