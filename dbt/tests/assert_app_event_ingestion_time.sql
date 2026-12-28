select event_id
from {{ ref('stg_app_events') }}
where source_ingested_at < event_timestamp
