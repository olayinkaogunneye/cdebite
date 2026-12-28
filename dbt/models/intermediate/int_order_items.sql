-- One row per order. A single line can contain several units.
select
    order_id,
    count(*) as item_lines,
    sum(quantity) as units,
    sum(line_total) as item_subtotal
from {{ ref('stg_order_items') }}
group by order_id
