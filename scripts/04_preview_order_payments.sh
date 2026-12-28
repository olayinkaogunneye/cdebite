#!/usr/bin/env bash
# Run from the project root. Preview the model without creating a view.
set -eu
model=dbt/models/intermediate/int_order_payments.sql
if [[ ! -r "$model" || ! -s "$model" ]]; then
    echo "Missing or empty model: $model" >&2
    exit 1
fi

bash scripts/dbt_nonprod.sh dev show --inline "
with payments as (
$(cat "$model")
)
select
    p.payment_outcome as outcome,
    p.payment_attempts as attempts,
    count(*) as orders,
    sum(p.payment_attempts) as payment_rows,
    sum(case
        when p.order_id is null or o.order_id is null then 1
        when p.currency is null or p.currency <> 'EUR' then 1
        when p.paid_amount is null then 1
        when p.payment_outcome = 'all_failed' and p.paid_amount = 0 then 0
        when p.payment_outcome in ('first_try_success', 'retry_success')
             and p.paid_amount = o.total_amount then 0
        else 1
    end) as review_rows
from payments p
full outer join {{ ref('stg_orders') }} o on p.order_id = o.order_id
group by p.payment_outcome, p.payment_attempts
order by attempts, outcome" --limit 50
