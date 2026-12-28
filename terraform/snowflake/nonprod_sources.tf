# The nonprod provider uses SYSADMIN with the development warehouse for views.
# Keep this schema outside the application map used for dbt write grants.
resource "snowflake_schema" "nonprod_source" {
  database            = snowflake_database.cdebite.name
  name                = "NONPROD_SOURCE"
  with_managed_access = "true"
  comment             = "Restricted read-only inputs for development and testing"
}

locals {
  nonprod_readers = toset(["CDEBITE_DEV_ROLE", "CDEBITE_TEST_ROLE"])

  # Keep both item snapshots. The staging model chooses the relevant batch.
  nonprod_queries = {
    ORDERS                          = <<-SQL
      SELECT order_id, order_status, subtotal_amount, delivery_fee,
             discount_amount, total_amount, updated_at, restaurant_id, placed_at,
             _source_system, _source_table, _batch_id, _ingested_at, _extraction_type
      FROM "CDEBITE_DB"."RAW"."ORDERS"
    SQL
    RESTAURANTS                     = <<-SQL
      SELECT restaurant_id, restaurant_name, cuisine_type, city,
             avg_prep_time_mins, is_active, updated_at,
             _source_system, _source_table, _batch_id, _ingested_at, _extraction_type
      FROM "CDEBITE_DB"."RAW"."RESTAURANTS"
    SQL
    RESTUARANT_COMMISSION_CONTRACTS = <<-SQL
      SELECT contract_id, restaurant_id, commission_pct, effective_from, effective_to,
             _source_system, _source_table, _batch_id, _ingested_at, _extraction_type
      FROM "CDEBITE_DB"."RAW"."RESTUARANT_COMMISSION_CONTRACTS"
    SQL
    ORDER_ITEMS                     = <<-SQL
      SELECT order_item_id, order_id, quantity, unit_price, line_total,
             _source_system, _source_table, _batch_id, _ingested_at, _extraction_type
      FROM "CDEBITE_DB"."RAW"."ORDER_ITEMS"
    SQL
    PAYMENTS                        = <<-SQL
      SELECT payment_id, order_id, payment_status, attempt_number,
             amount, currency, updated_at,
             _source_system, _source_table, _batch_id, _ingested_at, _extraction_type
      FROM "CDEBITE_DB"."RAW"."PAYMENTS"
    SQL
    SUPPORT_REFUNDS_DISPUTES        = <<-SQL
      SELECT ticket_id, order_id, refund_amount, status, created_at,
             _source_system, _source_table, _batch_id, _ingested_at, _extraction_type
      FROM "CDEBITE_DB"."RAW"."SUPPORT_REFUNDS_DISPUTES"
    SQL
    COURIERS                        = <<-SQL
      SELECT courier_id, city, vehicle_type, created_at,
             _source_system, _source_table, _batch_id,
             _ingested_at, _extraction_type
      FROM "CDEBITE_DB"."RAW"."COURIERS"
    SQL
    COURIER_SHIFTS_INCENTIVES       = <<-SQL
      SELECT shift_id, courier_id, city, vehicle_type,
             shift_start_ts, shift_end_ts,
             base_hourly_rate, peak_bonus_per_order,
             _source_system, _source_table, _batch_id,
             _ingested_at, _extraction_type
      FROM "CDEBITE_DB"."RAW"."COURIER_SHIFTS_INCENTIVES"
    SQL
    USERS                           = <<-SQL
      WITH users_input AS (
        SELECT
            user_id,
            city,
            signup_at,
            account_status,
            updated_at,
            NULLIF(TRIM(email), '') AS email_text,
            _source_system,
            _source_table,
            _batch_id,
            _ingested_at,
            _extraction_type
        FROM "CDEBITE_DB"."RAW"."USERS"
      )

      SELECT
          user_id,
          city,
          signup_at,
          account_status,
          updated_at,

          (email_text IS NULL) AS email_missing,

          COALESCE(
              email_text <> LOWER(email_text),
              FALSE
          ) AS email_has_uppercase,

          COALESCE(
              email_text NOT LIKE '_%@_%._%'
              OR email_text LIKE '%@%@%'
              OR email_text LIKE '% %',
              FALSE
          ) AS email_needs_review,

          _source_system,
          _source_table,
          _batch_id,
          _ingested_at,
          _extraction_type

      FROM users_input
    SQL
    MARKETING_CAMPAIGNS_PROMOS      = <<-SQL
      SELECT
          campaign_promo_id,
          campaign_name,
          promo_code,
          discount_type,
          discount_value,
          min_order_subtotal,
          start_date,
          end_date,
          target_city,
          _source_system,
          _source_table,
          _batch_id,
          _ingested_at,
          _extraction_type
      FROM "CDEBITE_DB"."RAW"."MARKETING_CAMPAIGNS_PROMOS"
    SQL
    APP_EVENTS                      = <<-SQL
      SELECT
          event_id,
          session_id,
          user_id,
          order_id,
          restaurant_id,
          event_name,
          event_timestamp,
          ingested_at,
          promo_code,
          device_platform,
          app_version,
          city,
          _source_system,
          _source_table,
          _batch_id,
          _ingested_at,
          _extraction_type
      FROM "CDEBITE_DB"."RAW"."APP_EVENTS"
    SQL
    DRIVER_GPS_PINGS                = <<-SQL
      SELECT
          ping_id,
          courier_id,
          order_id,
          ping_timestamp,
          received_at,
          speed_kmh,
          heading_deg,
          accuracy_m,
          courier_status,
          battery_pct,

          COALESCE(
              latitude BETWEEN -90 AND 90
              AND longitude BETWEEN -180 AND 180,
              FALSE
          ) AS location_in_range,

          _source_system,
          _source_table,
          _batch_id,
          _ingested_at,
          _extraction_type
      FROM "CDEBITE_DB"."RAW"."DRIVER_GPS_PINGS"
    SQL
  }
}

resource "snowflake_view" "nonprod_input" {
  provider = snowflake.nonprod
  for_each = local.nonprod_queries

  database  = snowflake_database.cdebite.name
  schema    = snowflake_schema.nonprod_source.name
  name      = each.key
  is_secure = "true"
  statement = trimspace(each.value)
}

resource "snowflake_grant_privileges_to_account_role" "nonprod_usage" {
  for_each = local.nonprod_readers

  account_role_name = snowflake_account_role.application[each.key].name
  privileges        = ["USAGE"]

  on_schema {
    schema_name = snowflake_schema.nonprod_source.fully_qualified_name
  }
}

resource "snowflake_grant_privileges_to_account_role" "nonprod_select" {
  for_each = {
    for pair in setproduct(local.nonprod_readers, keys(local.nonprod_queries)) :
    "${pair[0]}.${pair[1]}" => { role = pair[0], view = pair[1] }
  }

  account_role_name = snowflake_account_role.application[each.value.role].name
  privileges        = ["SELECT"]

  on_schema_object {
    object_type = "VIEW"
    object_name = snowflake_view.nonprod_input[each.value.view].fully_qualified_name
  }
}
