#!/usr/bin/env bash
# Run from the project root. Preview the local SQL before creating the view.
set -eu

model=dbt/models/intermediate/int_order_items.sql
if [[ ! -r "$model" || ! -s "$model" ]]; then
    echo "Missing or empty model: $model" >&2
    exit 1
fi

bash scripts/dbt_nonprod.sh dev show --inline "
with items as (
$(cat "$model")
)
select
    count(items.order_id) as item_orders,
    count(distinct items.order_id) as distinct_orders,
    sum(items.item_lines) as item_lines,
    sum(items.units) as units,
    count(case when items.order_id is null then 1 end) as missing_items,
    count(case when orders.order_id is null then 1 end) as orphan_groups,
    count(case when items.order_id is not null and orders.order_id is not null
                and (items.item_subtotal is null or orders.subtotal_amount is null
                     or items.item_subtotal <> orders.subtotal_amount)
               then 1 end) as subtotal_mismatches
from items
full outer join {{ ref('stg_orders') }} as orders
    on items.order_id = orders.order_id"
