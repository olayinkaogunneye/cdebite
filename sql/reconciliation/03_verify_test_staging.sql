-- Run in a dedicated worksheet. Only session settings change.
-- Compare the current Day 8 baseline to the twelve TEST views.
-- Snapshot sources use the latest visible full batch.
use role CDEBITE_TEST_ROLE;
use secondary roles none;
use warehouse CDEBITE_DEV_WH;

-- 1. Confirm all expected views and their owner.
select current_role() as active_role, current_warehouse() as warehouse_name,
       count(*) as expected_views_found,
       count(case when table_owner = 'CDEBITE_TEST_ROLE' then 1 end) as owned_by_test
from CDEBITE_DB.INFORMATION_SCHEMA.TABLES
where table_schema = 'TEST_STAGING' and table_type = 'VIEW'
  and table_name in (
      'STG_USERS',
      'STG_RESTAURANTS',
      'STG_COURIERS',
      'STG_ORDERS',
      'STG_ORDER_ITEMS',
      'STG_PAYMENTS',
      'STG_APP_EVENTS',
      'STG_DRIVER_GPS_PINGS',
      'STG_COURIER_SHIFTS_INCENTIVES',
      'STG_MARKETING_CAMPAIGNS_PROMOS',
      'STG_RESTAURANT_COMMISSION_CONTRACTS',
      'STG_SUPPORT_REFUNDS_DISPUTES'
  );

-- 2. Compare staged IDs with the secure sources and Day 8 counts.
with baseline as (
    select 'users' as dataset, 2000 as baseline_rows
    union all
    select 'restaurants' as dataset, 120 as baseline_rows
    union all
    select 'couriers' as dataset, 150 as baseline_rows
    union all
    select 'orders' as dataset, 15500 as baseline_rows
    union all
    select 'order_items' as dataset, 38754 as baseline_rows
    union all
    select 'payments' as dataset, 17327 as baseline_rows
    union all
    select 'app_events' as dataset, 77490 as baseline_rows
    union all
    select 'driver_gps_pings' as dataset, 79241 as baseline_rows
    union all
    select 'courier_shifts_incentives' as dataset, 3472 as baseline_rows
    union all
    select 'marketing_campaigns_promos' as dataset, 5 as baseline_rows
    union all
    select 'restaurant_commission_contracts' as dataset, 240 as baseline_rows
    union all
    select 'support_refunds_disputes' as dataset, 662 as baseline_rows
),
source_rows as (
    select 'users' as dataset, nullif(trim(user_id), '') as record_id
    from CDEBITE_DB.NONPROD_SOURCE.USERS
    union all
    select 'restaurants' as dataset, nullif(trim(restaurant_id), '') as record_id
    from CDEBITE_DB.NONPROD_SOURCE.RESTAURANTS
    union all
    select 'couriers' as dataset, nullif(trim(courier_id), '') as record_id
    from CDEBITE_DB.NONPROD_SOURCE.COURIERS
    where _extraction_type = 'full' and _batch_id = (
        select _batch_id from CDEBITE_DB.NONPROD_SOURCE.COURIERS
        where _extraction_type = 'full'
        group by _batch_id
        order by max(_ingested_at) desc, _batch_id desc
        limit 1
    )
    union all
    select 'orders' as dataset, nullif(trim(order_id), '') as record_id
    from CDEBITE_DB.NONPROD_SOURCE.ORDERS
    union all
    select 'order_items' as dataset, nullif(trim(order_item_id), '') as record_id
    from CDEBITE_DB.NONPROD_SOURCE.ORDER_ITEMS
    where _extraction_type = 'full' and _batch_id = (
        select _batch_id from CDEBITE_DB.NONPROD_SOURCE.ORDER_ITEMS
        where _extraction_type = 'full'
        group by _batch_id
        order by max(_ingested_at) desc, _batch_id desc
        limit 1
    )
    union all
    select 'payments' as dataset, nullif(trim(payment_id), '') as record_id
    from CDEBITE_DB.NONPROD_SOURCE.PAYMENTS
    union all
    select 'app_events' as dataset, nullif(trim(event_id), '') as record_id
    from CDEBITE_DB.NONPROD_SOURCE.APP_EVENTS
    union all
    select 'driver_gps_pings' as dataset, nullif(trim(ping_id), '') as record_id
    from CDEBITE_DB.NONPROD_SOURCE.DRIVER_GPS_PINGS
    union all
    select 'courier_shifts_incentives' as dataset, nullif(trim(shift_id), '') as record_id
    from CDEBITE_DB.NONPROD_SOURCE.COURIER_SHIFTS_INCENTIVES
    where _extraction_type = 'full' and _batch_id = (
        select _batch_id from CDEBITE_DB.NONPROD_SOURCE.COURIER_SHIFTS_INCENTIVES
        where _extraction_type = 'full'
        group by _batch_id
        order by max(_ingested_at) desc, _batch_id desc
        limit 1
    )
    union all
    select 'marketing_campaigns_promos' as dataset, nullif(trim(campaign_promo_id), '') as record_id
    from CDEBITE_DB.NONPROD_SOURCE.MARKETING_CAMPAIGNS_PROMOS
    where _extraction_type = 'full' and _batch_id = (
        select _batch_id from CDEBITE_DB.NONPROD_SOURCE.MARKETING_CAMPAIGNS_PROMOS
        where _extraction_type = 'full'
        group by _batch_id
        order by max(_ingested_at) desc, _batch_id desc
        limit 1
    )
    union all
    select 'restaurant_commission_contracts' as dataset, nullif(trim(contract_id), '') as record_id
    from CDEBITE_DB.NONPROD_SOURCE.RESTUARANT_COMMISSION_CONTRACTS
    where _extraction_type = 'full' and _batch_id = (
        select _batch_id from CDEBITE_DB.NONPROD_SOURCE.RESTUARANT_COMMISSION_CONTRACTS
        where _extraction_type = 'full'
        group by _batch_id
        order by max(_ingested_at) desc, _batch_id desc
        limit 1
    )
    union all
    select 'support_refunds_disputes' as dataset, nullif(trim(ticket_id), '') as record_id
    from CDEBITE_DB.NONPROD_SOURCE.SUPPORT_REFUNDS_DISPUTES
    where _extraction_type = 'full' and _batch_id = (
        select _batch_id from CDEBITE_DB.NONPROD_SOURCE.SUPPORT_REFUNDS_DISPUTES
        where _extraction_type = 'full'
        group by _batch_id
        order by max(_ingested_at) desc, _batch_id desc
        limit 1
    )
),
staged_rows as (
    select 'users' as dataset, nullif(trim(user_id), '') as record_id
    from CDEBITE_DB.TEST_STAGING.STG_USERS
    union all
    select 'restaurants' as dataset, nullif(trim(restaurant_id), '') as record_id
    from CDEBITE_DB.TEST_STAGING.STG_RESTAURANTS
    union all
    select 'couriers' as dataset, nullif(trim(courier_id), '') as record_id
    from CDEBITE_DB.TEST_STAGING.STG_COURIERS
    union all
    select 'orders' as dataset, nullif(trim(order_id), '') as record_id
    from CDEBITE_DB.TEST_STAGING.STG_ORDERS
    union all
    select 'order_items' as dataset, nullif(trim(order_item_id), '') as record_id
    from CDEBITE_DB.TEST_STAGING.STG_ORDER_ITEMS
    union all
    select 'payments' as dataset, nullif(trim(payment_id), '') as record_id
    from CDEBITE_DB.TEST_STAGING.STG_PAYMENTS
    union all
    select 'app_events' as dataset, nullif(trim(event_id), '') as record_id
    from CDEBITE_DB.TEST_STAGING.STG_APP_EVENTS
    union all
    select 'driver_gps_pings' as dataset, nullif(trim(ping_id), '') as record_id
    from CDEBITE_DB.TEST_STAGING.STG_DRIVER_GPS_PINGS
    union all
    select 'courier_shifts_incentives' as dataset, nullif(trim(shift_id), '') as record_id
    from CDEBITE_DB.TEST_STAGING.STG_COURIER_SHIFTS_INCENTIVES
    union all
    select 'marketing_campaigns_promos' as dataset, nullif(trim(campaign_promo_id), '') as record_id
    from CDEBITE_DB.TEST_STAGING.STG_MARKETING_CAMPAIGNS_PROMOS
    union all
    select 'restaurant_commission_contracts' as dataset, nullif(trim(contract_id), '') as record_id
    from CDEBITE_DB.TEST_STAGING.STG_RESTAURANT_COMMISSION_CONTRACTS
    union all
    select 'support_refunds_disputes' as dataset, nullif(trim(ticket_id), '') as record_id
    from CDEBITE_DB.TEST_STAGING.STG_SUPPORT_REFUNDS_DISPUTES
),
source_keys as (
    select dataset, record_id, count(*) as source_count
    from source_rows
    group by dataset, record_id
),
staged_keys as (
    select dataset, record_id, count(*) as staged_count
    from staged_rows
    group by dataset, record_id
),
coverage as (
    select
        coalesce(s.dataset, t.dataset) as dataset,
        count(s.record_id) as expected_ids,
        sum(coalesce(t.staged_count, 0)) as staging_rows,
        count(t.record_id) as distinct_staged_ids,
        count(case when s.record_id is not null and t.record_id is null then 1 end) as missing_ids,
        count(case when t.record_id is not null and s.record_id is null then 1 end) as unexpected_ids,
        sum(case when s.record_id is null then coalesce(s.source_count, 0) else 0 end) as blank_source_ids,
        sum(case when t.record_id is null then coalesce(t.staged_count, 0) else 0 end) as blank_staged_ids
    from source_keys s
    full outer join staged_keys t
        on s.dataset = t.dataset and s.record_id = t.record_id
    group by coalesce(s.dataset, t.dataset)
)
select b.dataset, b.baseline_rows, c.expected_ids, c.staging_rows,
       c.distinct_staged_ids, c.missing_ids, c.unexpected_ids,
       c.blank_source_ids, c.blank_staged_ids,
       case
           when c.expected_ids = b.baseline_rows
            and c.staging_rows = c.expected_ids
            and c.distinct_staged_ids = c.expected_ids
            and c.missing_ids = 0 and c.unexpected_ids = 0
            and c.blank_source_ids = 0 and c.blank_staged_ids = 0
           then 'OK' else 'REVIEW'
       end as result
from baseline b
left join coverage c on b.dataset = c.dataset
order by b.dataset;

-- 3. Check the original ID and exact amount against the same source batch.
select
    t.ticket_status,
    count(*) as tickets,
    count(distinct t.ticket_id) as distinct_tickets,
    count(case when t.original_order_id <> t.order_id then 1 end) as corrected,
    count(case when o.order_id is null then 1 end) as unmatched,
    count(case when s.ticket_id is null
                 or s.order_id is distinct from t.original_order_id
                 or s.refund_amount is distinct from t.refund_amount
               then 1 end) as source_mismatches,
    sum(t.refund_amount) as recorded_amount
from CDEBITE_DB.TEST_STAGING.STG_SUPPORT_REFUNDS_DISPUTES t
left join CDEBITE_DB.NONPROD_SOURCE.SUPPORT_REFUNDS_DISPUTES s
    on s._batch_id = t._batch_id and trim(s.ticket_id) = t.ticket_id
left join CDEBITE_DB.TEST_STAGING.STG_ORDERS o on o.order_id = t.order_id
group by t.ticket_status
order by t.ticket_status;

-- 4. Check the TEST failure table. Expect zero rows for this run.
select count(*) as remaining_audit_rows
from CDEBITE_DB.TEST_AUDIT.UNMATCHED_REFUND_ORDERS;
