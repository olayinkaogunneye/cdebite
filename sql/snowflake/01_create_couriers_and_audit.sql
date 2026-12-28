-- Day 7. Run in order in Snowsight. Stop on any error.
USE ROLE CDEBITE_INGESTION_ROLE;
USE SECONDARY ROLES NONE;
USE WAREHOUSE CDEBITE_PROD_WH;

-- Check for existing objects first. Expect zero rows on first use.
-- If either name exists, inspect its definition before proceeding.
SELECT table_schema, table_name, table_type
FROM CDEBITE_DB.INFORMATION_SCHEMA.TABLES
WHERE (table_schema = 'RAW' AND table_name = 'COURIERS')
   OR (table_schema = 'CONTROL' AND table_name = 'LOAD_AUDIT');

-- One row per courier per snapshot. Preserve the 6 source and 5 ingestion fields.
CREATE TABLE CDEBITE_DB.RAW.COURIERS (
    COURIER_ID       VARCHAR NOT NULL,
    FULL_NAME        VARCHAR NOT NULL,
    PHONE_NUMBER     VARCHAR,
    CITY             VARCHAR NOT NULL,
    VEHICLE_TYPE     VARCHAR NOT NULL,
    CREATED_AT       TIMESTAMP_LTZ(6) NOT NULL,
    _SOURCE_SYSTEM   VARCHAR NOT NULL,
    _SOURCE_TABLE    VARCHAR NOT NULL,
    _BATCH_ID        VARCHAR NOT NULL,
    _INGESTED_AT     TIMESTAMP_LTZ(6) NOT NULL,
    _EXTRACTION_TYPE VARCHAR NOT NULL
);

-- Shared across datasets. One entry per successful, reconciled batch.
-- A committed empty batch has zero expected and loaded rows.
CREATE TABLE CDEBITE_DB.CONTROL.LOAD_AUDIT (
    SOURCE_SYSTEM       VARCHAR NOT NULL,
    SOURCE_TABLE        VARCHAR NOT NULL,
    BATCH_ID            VARCHAR NOT NULL,
    EXTRACTION_TYPE     VARCHAR NOT NULL,
    SOURCE_BUCKET       VARCHAR NOT NULL,
    MANIFEST_KEY        VARCHAR NOT NULL,
    MANIFEST_VERSION_ID VARCHAR NOT NULL,
    DATA_KEY            VARCHAR NOT NULL,
    DATA_VERSION_ID     VARCHAR NOT NULL,
    DATA_SHA256         VARCHAR(64) NOT NULL,
    EXPECTED_ROWS       NUMBER(38,0) NOT NULL,
    LOADED_ROWS         NUMBER(38,0) NOT NULL,
    COPY_QUERY_ID       VARCHAR,
    LOADED_AT           TIMESTAMP_LTZ(9) DEFAULT CURRENT_TIMESTAMP()
);

-- Verify both layouts and actual counts without displaying personal records.
SELECT table_schema, table_name, COUNT(*) AS column_count
FROM CDEBITE_DB.INFORMATION_SCHEMA.COLUMNS
WHERE (table_schema = 'RAW' AND table_name = 'COURIERS')
   OR (table_schema = 'CONTROL' AND table_name = 'LOAD_AUDIT')
GROUP BY table_schema, table_name
ORDER BY table_schema;

SELECT 'RAW.COURIERS' AS target_table, COUNT(*) AS rows_present
FROM CDEBITE_DB.RAW.COURIERS
UNION ALL
SELECT 'CONTROL.LOAD_AUDIT', COUNT(*)
FROM CDEBITE_DB.CONTROL.LOAD_AUDIT;
