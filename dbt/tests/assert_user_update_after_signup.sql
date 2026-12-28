-- Creation and first update can occur at the same instant.
select user_id, _batch_id
from {{ ref('stg_users') }}
where updated_at < signup_at
