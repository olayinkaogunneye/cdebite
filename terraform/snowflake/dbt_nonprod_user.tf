# Only the public key is needed to provision the Snowflake service user.
locals {
  dbt_nonprod_public_pem = trimspace(file(pathexpand("~/.config/cdebite/snowflake/dbt_nonprod_key.pub")))
  dbt_nonprod_public_key = replace(
    trimsuffix(trimprefix(local.dbt_nonprod_public_pem, "-----BEGIN PUBLIC KEY-----"), "-----END PUBLIC KEY-----"),
    "/[[:space:]]+/", ""
  )
}

resource "snowflake_service_user" "dbt_nonprod" {
  provider = snowflake.useradmin

  name                           = "CDEBITE_DBT_NONPROD"
  default_role                   = snowflake_account_role.application["CDEBITE_DEV_ROLE"].name
  default_secondary_roles_option = "NONE"
  default_warehouse              = snowflake_warehouse.dev.name
  rsa_public_key                 = local.dbt_nonprod_public_key
  comment                        = "CDEBite dbt development and testing"

  lifecycle {
    precondition {
      condition = (
        startswith(local.dbt_nonprod_public_pem, "-----BEGIN PUBLIC KEY-----") &&
        endswith(local.dbt_nonprod_public_pem, "-----END PUBLIC KEY-----") &&
        can(regex("^[A-Za-z0-9+/]+={0,2}$", local.dbt_nonprod_public_key))
      )
      error_message = "Expected a PEM public key in dbt_nonprod_key.pub."
    }
  }
}

resource "snowflake_grant_account_role" "dbt_dev_to_nonprod_user" {
  provider = snowflake.useradmin

  role_name = snowflake_account_role.application["CDEBITE_DEV_ROLE"].name
  user_name = snowflake_service_user.dbt_nonprod.name
}
