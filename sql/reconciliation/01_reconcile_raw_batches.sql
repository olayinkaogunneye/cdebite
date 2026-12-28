-- Read-only. Expected totals reflect the Day 7 preview only.
USE ROLE CDEBITE_INGESTION_ROLE;
USE SECONDARY ROLES NONE;
USE WAREHOUSE CDEBITE_PROD_WH;

-- Aggregate each table before joining so the audit counts are not multiplied.
WITH raw_batches AS (
    SELECT 'users' AS dataset, _batch_id AS batch_id, COUNT(*) AS raw_rows
    FROM CDEBITE_DB.RAW.USERS
    GROUP BY _batch_id
    UNION ALL
    SELECT 'restaurants' AS dataset, _batch_id AS batch_id, COUNT(*) AS raw_rows
    FROM CDEBITE_DB.RAW.RESTAURANTS
    GROUP BY _batch_id
    UNION ALL
    SELECT 'couriers' AS dataset, _batch_id AS batch_id, COUNT(*) AS raw_rows
    FROM CDEBITE_DB.RAW.COURIERS
    GROUP BY _batch_id
    UNION ALL
    SELECT 'orders' AS dataset, _batch_id AS batch_id, COUNT(*) AS raw_rows
    FROM CDEBITE_DB.RAW.ORDERS
    GROUP BY _batch_id
    UNION ALL
    SELECT 'order_items' AS dataset, _batch_id AS batch_id, COUNT(*) AS raw_rows
    FROM CDEBITE_DB.RAW.ORDER_ITEMS
    GROUP BY _batch_id
    UNION ALL
    SELECT 'payments' AS dataset, _batch_id AS batch_id, COUNT(*) AS raw_rows
    FROM CDEBITE_DB.RAW.PAYMENTS
    GROUP BY _batch_id
    UNION ALL
    SELECT 'app_events' AS dataset, _batch_id AS batch_id, COUNT(*) AS raw_rows
    FROM CDEBITE_DB.RAW.APP_EVENTS
    GROUP BY _batch_id
    UNION ALL
    SELECT 'driver_gps_pings' AS dataset, _batch_id AS batch_id, COUNT(*) AS raw_rows
    FROM CDEBITE_DB.RAW.DRIVER_GPS_PINGS
    GROUP BY _batch_id
    UNION ALL
    SELECT 'courier_shifts_incentives' AS dataset, _batch_id AS batch_id, COUNT(*) AS raw_rows
    FROM CDEBITE_DB.RAW.COURIER_SHIFTS_INCENTIVES
    GROUP BY _batch_id
    UNION ALL
    SELECT 'marketing_campaigns_promos' AS dataset, _batch_id AS batch_id, COUNT(*) AS raw_rows
    FROM CDEBITE_DB.RAW.MARKETING_CAMPAIGNS_PROMOS
    GROUP BY _batch_id
    UNION ALL
    SELECT 'restuarant_commission_contracts' AS dataset, _batch_id AS batch_id, COUNT(*) AS raw_rows
    FROM CDEBITE_DB.RAW.RESTUARANT_COMMISSION_CONTRACTS
    GROUP BY _batch_id
    UNION ALL
    SELECT 'support_refunds_disputes' AS dataset, _batch_id AS batch_id, COUNT(*) AS raw_rows
    FROM CDEBITE_DB.RAW.SUPPORT_REFUNDS_DISPUTES
    GROUP BY _batch_id
),
audit_batches AS (
    SELECT source_table AS dataset, batch_id, COUNT(*) AS receipts,
           SUM(expected_rows) AS expected_rows, SUM(loaded_rows) AS loaded_rows
    FROM CDEBITE_DB.CONTROL.LOAD_AUDIT
    GROUP BY source_table, batch_id
),
-- Empty increments should have a receipt and no corresponding RAW rows.
checked AS (
    SELECT COALESCE(a.dataset, r.dataset) AS dataset,
           COALESCE(a.receipts, 0) AS receipts,
           COALESCE(r.raw_rows, 0) AS raw_rows,
           CASE WHEN a.expected_rows = 0 THEN 1 ELSE 0 END AS empty_batch,
           CASE WHEN a.receipts = 1 AND a.expected_rows = a.loaded_rows
                     AND a.loaded_rows = COALESCE(r.raw_rows, 0)
                THEN 0 ELSE 1 END AS mismatch
    FROM audit_batches a
    FULL OUTER JOIN raw_batches r
        ON a.dataset = r.dataset AND a.batch_id = r.batch_id
),
totals AS (
    SELECT dataset, SUM(receipts) AS audit_rows, SUM(raw_rows) AS raw_rows,
           SUM(empty_batch) AS empty_batches, SUM(mismatch) AS mismatches
    FROM checked
    GROUP BY dataset
),
preview AS (
    SELECT 'users' AS dataset, 2 AS batches, 2000 AS total_rows, 1 AS empty_batches
    UNION ALL
    SELECT 'restaurants' AS dataset, 2 AS batches, 120 AS total_rows, 1 AS empty_batches
    UNION ALL
    SELECT 'couriers' AS dataset, 2 AS batches, 300 AS total_rows, 0 AS empty_batches
    UNION ALL
    SELECT 'orders' AS dataset, 2 AS batches, 15500 AS total_rows, 1 AS empty_batches
    UNION ALL
    SELECT 'order_items' AS dataset, 2 AS batches, 77508 AS total_rows, 0 AS empty_batches
    UNION ALL
    SELECT 'payments' AS dataset, 2 AS batches, 17327 AS total_rows, 1 AS empty_batches
    UNION ALL
    SELECT 'app_events' AS dataset, 31 AS batches, 77490 AS total_rows, 0 AS empty_batches
    UNION ALL
    SELECT 'driver_gps_pings' AS dataset, 31 AS batches, 80073 AS total_rows, 0 AS empty_batches
    UNION ALL
    SELECT 'courier_shifts_incentives' AS dataset, 1 AS batches, 3472 AS total_rows, 0 AS empty_batches
    UNION ALL
    SELECT 'marketing_campaigns_promos' AS dataset, 1 AS batches, 5 AS total_rows, 0 AS empty_batches
    UNION ALL
    SELECT 'restuarant_commission_contracts' AS dataset, 1 AS batches, 240 AS total_rows, 0 AS empty_batches
    UNION ALL
    SELECT 'support_refunds_disputes' AS dataset, 1 AS batches, 662 AS total_rows, 0 AS empty_batches
)
SELECT COALESCE(p.dataset, t.dataset) AS dataset,
       t.audit_rows, t.raw_rows, t.empty_batches, t.mismatches,
       CASE WHEN t.audit_rows = p.batches AND t.raw_rows = p.total_rows
                 AND t.empty_batches = p.empty_batches AND t.mismatches = 0
            THEN 'OK' ELSE 'CHECK' END AS result
FROM preview p
FULL OUTER JOIN totals t ON p.dataset = t.dataset
ORDER BY 1;
