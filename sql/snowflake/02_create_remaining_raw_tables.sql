-- Day 7. Run section 1 first. No inserts or replacements.
USE ROLE CDEBITE_INGESTION_ROLE;
USE SECONDARY ROLES NONE;
USE WAREHOUSE CDEBITE_PROD_WH;

-- 1. Only COURIERS is expected before the first run.
-- Review any other existing names before running section 2.
SHOW TABLES IN SCHEMA CDEBITE_DB.RAW;

-- 2. Create the remaining tables. Existing tables are left untouched.

-- PostgreSQL
CREATE TABLE IF NOT EXISTS CDEBITE_DB.RAW.USERS (
    USER_ID                  VARCHAR NOT NULL,
    FULL_NAME                VARCHAR NOT NULL,
    EMAIL                    VARCHAR NOT NULL,
    PHONE_NUMBER             VARCHAR,
    CITY                     VARCHAR NOT NULL,
    SIGNUP_AT                TIMESTAMP_LTZ(6) NOT NULL,
    ACCOUNT_STATUS           VARCHAR NOT NULL,
    UPDATED_AT               TIMESTAMP_LTZ(6) NOT NULL,
    _SOURCE_SYSTEM           VARCHAR NOT NULL,
    _SOURCE_TABLE            VARCHAR NOT NULL,
    _BATCH_ID                VARCHAR NOT NULL,
    _INGESTED_AT             TIMESTAMP_LTZ(6) NOT NULL,
    _EXTRACTION_TYPE         VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS CDEBITE_DB.RAW.RESTAURANTS (
    RESTAURANT_ID            VARCHAR NOT NULL,
    RESTAURANT_NAME          VARCHAR NOT NULL,
    CUISINE_TYPE             VARCHAR NOT NULL,
    CITY                     VARCHAR NOT NULL,
    STREET_ADDRESS           VARCHAR NOT NULL,
    LATITUDE                 NUMBER(9,6),
    LONGITUDE                NUMBER(9,6),
    AVG_PREP_TIME_MINS       NUMBER(10,0),
    IS_ACTIVE                BOOLEAN NOT NULL,
    CREATED_AT               TIMESTAMP_LTZ(6) NOT NULL,
    UPDATED_AT               TIMESTAMP_LTZ(6) NOT NULL,
    _SOURCE_SYSTEM           VARCHAR NOT NULL,
    _SOURCE_TABLE            VARCHAR NOT NULL,
    _BATCH_ID                VARCHAR NOT NULL,
    _INGESTED_AT             TIMESTAMP_LTZ(6) NOT NULL,
    _EXTRACTION_TYPE         VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS CDEBITE_DB.RAW.ORDERS (
    ORDER_ID                 VARCHAR NOT NULL,
    USER_ID                  VARCHAR NOT NULL,
    RESTAURANT_ID            VARCHAR NOT NULL,
    DELIVERY_LATITUDE        NUMBER(9,6),
    DELIVERY_LONGITUDE       NUMBER(9,6),
    COURIER_ID               VARCHAR,
    PROMO_CODE               VARCHAR,
    ORDER_STATUS             VARCHAR NOT NULL,
    SUBTOTAL_AMOUNT          NUMBER(10,2) NOT NULL,
    DELIVERY_FEE             NUMBER(10,2) NOT NULL,
    DISCOUNT_AMOUNT          NUMBER(10,2) NOT NULL,
    TOTAL_AMOUNT             NUMBER(10,2) NOT NULL,
    PLACED_AT                TIMESTAMP_LTZ(6) NOT NULL,
    PREPARING_AT             TIMESTAMP_LTZ(6),
    PICKED_UP_AT             TIMESTAMP_LTZ(6),
    DELIVERED_AT             TIMESTAMP_LTZ(6),
    CANCELLED_AT             TIMESTAMP_LTZ(6),
    UPDATED_AT               TIMESTAMP_LTZ(6) NOT NULL,
    _SOURCE_SYSTEM           VARCHAR NOT NULL,
    _SOURCE_TABLE            VARCHAR NOT NULL,
    _BATCH_ID                VARCHAR NOT NULL,
    _INGESTED_AT             TIMESTAMP_LTZ(6) NOT NULL,
    _EXTRACTION_TYPE         VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS CDEBITE_DB.RAW.ORDER_ITEMS (
    ORDER_ITEM_ID            VARCHAR NOT NULL,
    ORDER_ID                 VARCHAR NOT NULL,
    ITEM_NAME                VARCHAR NOT NULL,
    ITEM_CATEGORY            VARCHAR,
    QUANTITY                 NUMBER(10,0) NOT NULL,
    UNIT_PRICE               NUMBER(10,2) NOT NULL,
    LINE_TOTAL               NUMBER(10,2) NOT NULL,
    CREATED_AT               TIMESTAMP_LTZ(6) NOT NULL,
    _SOURCE_SYSTEM           VARCHAR NOT NULL,
    _SOURCE_TABLE            VARCHAR NOT NULL,
    _BATCH_ID                VARCHAR NOT NULL,
    _INGESTED_AT             TIMESTAMP_LTZ(6) NOT NULL,
    _EXTRACTION_TYPE         VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS CDEBITE_DB.RAW.PAYMENTS (
    PAYMENT_ID               VARCHAR NOT NULL,
    ORDER_ID                 VARCHAR NOT NULL,
    PAYMENT_METHOD           VARCHAR NOT NULL,
    PAYMENT_STATUS           VARCHAR NOT NULL,
    AMOUNT                   NUMBER(10,2) NOT NULL,
    CURRENCY                 VARCHAR NOT NULL,
    PROVIDER_TXN_REF         VARCHAR,
    ATTEMPT_NUMBER           NUMBER(10,0) NOT NULL,
    CREATED_AT               TIMESTAMP_LTZ(6) NOT NULL,
    UPDATED_AT               TIMESTAMP_LTZ(6) NOT NULL,
    _SOURCE_SYSTEM           VARCHAR NOT NULL,
    _SOURCE_TABLE            VARCHAR NOT NULL,
    _BATCH_ID                VARCHAR NOT NULL,
    _INGESTED_AT             TIMESTAMP_LTZ(6) NOT NULL,
    _EXTRACTION_TYPE         VARCHAR NOT NULL
);


-- S3
CREATE TABLE IF NOT EXISTS CDEBITE_DB.RAW.APP_EVENTS (
    EVENT_ID                 VARCHAR,
    SESSION_ID               VARCHAR,
    USER_ID                  VARCHAR,
    ORDER_ID                 VARCHAR,
    RESTAURANT_ID            VARCHAR,
    EVENT_NAME               VARCHAR,
    EVENT_TIMESTAMP          TIMESTAMP_LTZ(6),
    INGESTED_AT              TIMESTAMP_LTZ(6),
    PROMO_CODE               VARCHAR,
    DEVICE_PLATFORM          VARCHAR,
    APP_VERSION              VARCHAR,
    CITY                     VARCHAR,
    EVENT_PROPERTIES         VARCHAR,
    _SOURCE_SYSTEM           VARCHAR NOT NULL,
    _SOURCE_TABLE            VARCHAR NOT NULL,
    _BATCH_ID                VARCHAR NOT NULL,
    _INGESTED_AT             TIMESTAMP_LTZ(6) NOT NULL,
    _EXTRACTION_TYPE         VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS CDEBITE_DB.RAW.DRIVER_GPS_PINGS (
    PING_ID                  VARCHAR,
    COURIER_ID               VARCHAR,
    ORDER_ID                 VARCHAR,
    PING_TIMESTAMP           TIMESTAMP_LTZ(6),
    RECEIVED_AT              TIMESTAMP_LTZ(6),
    LATITUDE                 FLOAT,
    LONGITUDE                FLOAT,
    SPEED_KMH                FLOAT,
    HEADING_DEG              FLOAT,
    ACCURACY_M               FLOAT,
    COURIER_STATUS           VARCHAR,
    BATTERY_PCT              NUMBER(19,0),
    _SOURCE_SYSTEM           VARCHAR NOT NULL,
    _SOURCE_TABLE            VARCHAR NOT NULL,
    _BATCH_ID                VARCHAR NOT NULL,
    _INGESTED_AT             TIMESTAMP_LTZ(6) NOT NULL,
    _EXTRACTION_TYPE         VARCHAR NOT NULL
);


-- Google Sheets
CREATE TABLE IF NOT EXISTS CDEBITE_DB.RAW.COURIER_SHIFTS_INCENTIVES (
    SHIFT_ID                 VARCHAR,
    COURIER_ID               VARCHAR,
    CITY                     VARCHAR,
    VEHICLE_TYPE             VARCHAR,
    SHIFT_START_TS           TIMESTAMP_LTZ(6),
    SHIFT_END_TS             TIMESTAMP_LTZ(6),
    BASE_HOURLY_RATE         NUMBER(18,6),
    PEAK_BONUS_PER_ORDER     NUMBER(18,6),
    _SOURCE_SYSTEM           VARCHAR NOT NULL,
    _SOURCE_TABLE            VARCHAR NOT NULL,
    _BATCH_ID                VARCHAR NOT NULL,
    _INGESTED_AT             TIMESTAMP_LTZ(6) NOT NULL,
    _EXTRACTION_TYPE         VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS CDEBITE_DB.RAW.MARKETING_CAMPAIGNS_PROMOS (
    CAMPAIGN_PROMO_ID        VARCHAR,
    CAMPAIGN_NAME            VARCHAR,
    PROMO_CODE               VARCHAR,
    DISCOUNT_TYPE            VARCHAR,
    DISCOUNT_VALUE           NUMBER(18,6),
    MIN_ORDER_SUBTOTAL       NUMBER(18,6),
    START_DATE               DATE,
    END_DATE                 DATE,
    TARGET_CITY              VARCHAR,
    _SOURCE_SYSTEM           VARCHAR NOT NULL,
    _SOURCE_TABLE            VARCHAR NOT NULL,
    _BATCH_ID                VARCHAR NOT NULL,
    _INGESTED_AT             TIMESTAMP_LTZ(6) NOT NULL,
    _EXTRACTION_TYPE         VARCHAR NOT NULL
);

-- Preserve the original sheet spelling for manifest matching.
CREATE TABLE IF NOT EXISTS CDEBITE_DB.RAW.RESTUARANT_COMMISSION_CONTRACTS (
    CONTRACT_ID              VARCHAR,
    RESTAURANT_ID            VARCHAR,
    RESTAURANT_NAME          VARCHAR,
    COMMISSION_PCT           NUMBER(18,6),
    ONBOARDING_FEE           NUMBER(18,6),
    EFFECTIVE_FROM           DATE,
    EFFECTIVE_TO             DATE,
    _SOURCE_SYSTEM           VARCHAR NOT NULL,
    _SOURCE_TABLE            VARCHAR NOT NULL,
    _BATCH_ID                VARCHAR NOT NULL,
    _INGESTED_AT             TIMESTAMP_LTZ(6) NOT NULL,
    _EXTRACTION_TYPE         VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS CDEBITE_DB.RAW.SUPPORT_REFUNDS_DISPUTES (
    TICKET_ID                VARCHAR,
    ORDER_ID                 VARCHAR,
    REASON                   VARCHAR,
    REFUND_AMOUNT            NUMBER(18,6),
    STATUS                   VARCHAR,
    CREATED_AT               TIMESTAMP_LTZ(6),
    _SOURCE_SYSTEM           VARCHAR NOT NULL,
    _SOURCE_TABLE            VARCHAR NOT NULL,
    _BATCH_ID                VARCHAR NOT NULL,
    _INGESTED_AT             TIMESTAMP_LTZ(6) NOT NULL,
    _EXTRACTION_TYPE         VARCHAR NOT NULL
);

-- 3. Expect 12 rows, all OK. Counts alone do not verify column types.
WITH expected AS (
    SELECT column1 AS table_name, column2 AS expected_columns
    FROM VALUES
        ('COURIERS', 11),
        ('USERS', 13),
        ('RESTAURANTS', 16),
        ('ORDERS', 23),
        ('ORDER_ITEMS', 13),
        ('PAYMENTS', 15),
        ('APP_EVENTS', 18),
        ('DRIVER_GPS_PINGS', 17),
        ('COURIER_SHIFTS_INCENTIVES', 13),
        ('MARKETING_CAMPAIGNS_PROMOS', 14),
        ('RESTUARANT_COMMISSION_CONTRACTS', 12),
        ('SUPPORT_REFUNDS_DISPUTES', 11)
)
SELECT e.table_name, e.expected_columns, COUNT(c.column_name) AS actual_columns,
       IFF(COUNT(c.column_name) = e.expected_columns, 'OK', 'CHECK') AS result
FROM expected e
LEFT JOIN CDEBITE_DB.INFORMATION_SCHEMA.COLUMNS c
    ON c.table_schema = 'RAW' AND c.table_name = e.table_name
GROUP BY e.table_name, e.expected_columns
ORDER BY e.table_name;
