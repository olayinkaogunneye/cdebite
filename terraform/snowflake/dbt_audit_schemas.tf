# Each dbt role can write failure tables only in its own audit schema.
locals {
  dbt_audit_roles = {
    DEV_AUDIT  = "CDEBITE_DEV_ROLE"
    TEST_AUDIT = "CDEBITE_TEST_ROLE"
    PROD_AUDIT = "CDEBITE_PROD_ROLE"
  }
}

resource "snowflake_schema" "dbt_audit" {
  for_each = local.dbt_audit_roles

  database            = snowflake_database.cdebite.name
  name                = each.key
  with_managed_access = "true"
  comment             = "Latest failure rows for selected dbt tests"
}

resource "snowflake_grant_privileges_to_account_role" "dbt_audit" {
  for_each = local.dbt_audit_roles

  account_role_name = snowflake_account_role.application[each.value].name
  privileges        = ["USAGE", "CREATE TABLE"]

  on_schema {
    schema_name = snowflake_schema.dbt_audit[each.key].fully_qualified_name
  }
}
