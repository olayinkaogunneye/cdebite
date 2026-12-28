{{ config(severity='warn') }}

select user_id, _batch_id, email_missing, email_needs_review
from {{ ref('stg_users') }}
where email_missing or email_needs_review
