resource "snowflake_grant_account_role" "application_to_sysadmin" {
  provider = snowflake.useradmin
  for_each = snowflake_account_role.application

  role_name        = each.value.name
  parent_role_name = "SYSADMIN"
}

resource "snowflake_grant_privileges_to_account_role" "database_usage" {
  for_each = snowflake_account_role.application

  account_role_name = each.value.name
  privileges        = ["USAGE"]

  on_account_object {
    object_type = "DATABASE"
    object_name = snowflake_database.cdebite.name
  }
}

resource "snowflake_grant_privileges_to_account_role" "warehouse_usage" {
  for_each = snowflake_account_role.application

  account_role_name = each.value.name
  privileges        = ["USAGE"]

  on_account_object {
    object_type = "WAREHOUSE"
    object_name = contains(
      ["CDEBITE_DEV_ROLE", "CDEBITE_TEST_ROLE"],
      each.key
    ) ? snowflake_warehouse.dev.name : snowflake_warehouse.prod.name
  }
}

resource "snowflake_grant_privileges_to_account_role" "transformation_schemas" {
  for_each = {
    for name, schema in snowflake_schema.application : name => schema
    if name != "RAW" && name != "CONTROL"
  }

  account_role_name = snowflake_account_role.application["CDEBITE_${split("_", each.key)[0]}_ROLE"].name
  privileges        = ["USAGE", "CREATE TABLE", "CREATE VIEW"]

  on_schema {
    schema_name = each.value.fully_qualified_name
  }
}


resource "snowflake_grant_privileges_to_account_role" "ingestion_schemas" {
  for_each = {
    RAW     = ["USAGE", "CREATE TABLE", "CREATE STAGE"]
    CONTROL = ["USAGE", "CREATE TABLE"]
  }

  account_role_name = snowflake_account_role.application["CDEBITE_INGESTION_ROLE"].name
  privileges        = each.value

  on_schema {
    schema_name = snowflake_schema.application[each.key].fully_qualified_name
  }
}


resource "snowflake_grant_privileges_to_account_role" "prod_raw_usage" {
  account_role_name = snowflake_account_role.application["CDEBITE_PROD_ROLE"].name
  privileges        = ["USAGE"]

  on_schema {
    schema_name = snowflake_schema.application["RAW"].fully_qualified_name
  }
}


resource "snowflake_grant_privileges_to_account_role" "prod_raw_future_tables" {
  account_role_name = snowflake_account_role.application["CDEBITE_PROD_ROLE"].name
  privileges        = ["SELECT"]

  on_schema_object {
    future {
      object_type_plural = "TABLES"
      in_schema          = snowflake_schema.application["RAW"].fully_qualified_name
    }
  }
}
