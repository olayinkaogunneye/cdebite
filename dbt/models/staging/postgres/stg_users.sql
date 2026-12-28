-- An incremental batch contains only changed users. Rank across all batches.
with ranked_users as (
    select
        nullif(trim(user_id), '') as user_id,
        nullif(trim(city), '') as city,
        signup_at,
        nullif(lower(trim(account_status)), '') as account_status,
        updated_at,
        {% if target.name == 'prod' %}
        nullif(trim(email), '') as email_text,
        {% else %}
        email_missing,
        email_has_uppercase,
        email_needs_review,
        {% endif %}
        _source_system,
        _source_table,
        _batch_id,
        _ingested_at,
        _extraction_type,
        row_number() over (
            partition by nullif(trim(user_id), '')
            order by updated_at desc nulls last,
                     _ingested_at desc nulls last,
                     _batch_id desc
        ) as version_rank
    from {{ source('postgres', 'users') }}
)

-- Expose the same 13 columns everywhere. Contact details stay out of staging.
select
    user_id,
    city,
    signup_at,
    account_status,
    updated_at,
    {% if target.name == 'prod' %}
    (email_text is null) as email_missing,
    coalesce(email_text <> lower(email_text), false) as email_has_uppercase,
    coalesce(
        email_text not like '_%@_%._%'
        or email_text like '%@%@%'
        or email_text like '% %',
        false
    ) as email_needs_review,
    {% else %}
    email_missing,
    email_has_uppercase,
    email_needs_review,
    {% endif %}
    _source_system,
    _source_table,
    _batch_id,
    _ingested_at,
    _extraction_type
from ranked_users
where version_rank = 1
