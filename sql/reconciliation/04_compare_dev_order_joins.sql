-- Use a dedicated worksheet. Only session settings change.
use role CDEBITE_DEV_ROLE;
use secondary roles none;
use warehouse CDEBITE_DEV_WH;

-- 1. Confirm both views and their owner.
select table_schema, table_name, table_type, table_owner
from CDEBITE_DB.INFORMATION_SCHEMA.TABLES
where table_schema = 'DEV_INTERMEDIATE'
  and table_name in ('INT_ORDER_ITEMS', 'INT_ORDER_PAYMENTS')
order by table_name;

-- 2. Compare the same measures at three grains.
-- Item subtotals include cancelled orders. Payments count successes only.
with orders as (
    select order_id from CDEBITE_DB.DEV_STAGING.STG_ORDERS
),
items as (
    select order_id, quantity, line_total
    from CDEBITE_DB.DEV_STAGING.STG_ORDER_ITEMS
),
payments as (
    select order_id, upper(trim(currency)) as currency_code,
           case when lower(trim(payment_status)) = 'succeeded' then amount else 0 end as paid
    from CDEBITE_DB.DEV_STAGING.STG_PAYMENTS
),
baseline as (
    -- Read each measure independently so no join can repeat it.
    select
        count(*) as row_count,
        count(distinct order_id) as distinct_orders,
        (select count(*) from items) as item_lines,
        (select sum(quantity) from items) as units,
        (select count(*) from payments) as attempts,
        (select sum(line_total) from items) as subtotal,
        (select sum(paid) from payments) as paid
    from orders
),
direct_join as (
    -- Deliberately show the fanout from joining both detail tables.
    select
        count(*) as row_count,
        count(distinct o.order_id) as distinct_orders,
        count(i.order_id) as item_lines,
        sum(i.quantity) as units,
        count(p.order_id) as attempts,
        sum(i.line_total) as subtotal,
        sum(p.paid) as paid
    from orders o
    left join items i on i.order_id = o.order_id
    left join payments p on p.order_id = o.order_id
),
order_join as (
    select
        count(*) as row_count,
        count(distinct o.order_id) as distinct_orders,
        sum(i.item_lines) as item_lines,
        sum(i.units) as units,
        sum(p.payment_attempts) as attempts,
        sum(i.item_subtotal) as subtotal,
        sum(p.paid_amount) as paid
    from orders o
    left join CDEBITE_DB.DEV_INTERMEDIATE.INT_ORDER_ITEMS i on i.order_id = o.order_id
    left join CDEBITE_DB.DEV_INTERMEDIATE.INT_ORDER_PAYMENTS p on p.order_id = o.order_id
),
comparison as (
    select '1. Independent baseline' as method, b.* from baseline b
    union all
    select '2. Direct join', d.* from direct_join d
    union all
    select '3. Intermediate join', j.* from order_join j
),
currency_check as (
    select count(*) > 0 and count(*) = count(case when currency_code = 'EUR' then 1 end) as all_eur
    from payments
)
select c.method, c.row_count, c.distinct_orders, c.item_lines, c.units, c.attempts,
       case when x.all_eur then c.subtotal end as subtotal_eur,
       case when x.all_eur then c.paid end as paid_eur,
       case when x.all_eur then c.subtotal - b.subtotal end as subtotal_delta_eur,
       case when x.all_eur then c.paid - b.paid end as paid_delta_eur
from comparison c
cross join baseline b
cross join currency_check x
order by c.method;
