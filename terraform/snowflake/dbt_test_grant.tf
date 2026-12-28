resource "snowflake_grant_account_role" "dbt_test_to_nonprod_user" {
  provider = snowflake.useradmin

  role_name = snowflake_account_role.application["CDEBITE_TEST_ROLE"].name
  user_name = snowflake_service_user.dbt_nonprod.name
}
