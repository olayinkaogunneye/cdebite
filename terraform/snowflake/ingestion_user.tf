# Only the public key is needed to provision the Snowflake service user.
locals {
  ingestion_public_pem = trimspace(file(pathexpand("~/.config/cdebite/snowflake/ingestion_key.pub")))
  ingestion_public_key = replace(
    trimsuffix(trimprefix(local.ingestion_public_pem, "-----BEGIN PUBLIC KEY-----"), "-----END PUBLIC KEY-----"),
    "/[[:space:]]+/", ""
  )
}

resource "snowflake_service_user" "ingestion" {
  provider = snowflake.useradmin

  name              = "CDEBITE_INGESTION"
  default_role      = snowflake_account_role.application["CDEBITE_INGESTION_ROLE"].name
  default_warehouse = snowflake_warehouse.prod.name
  rsa_public_key    = local.ingestion_public_key
  comment           = "CDEBite Python ingestion and batch auditing"

  lifecycle {
    precondition {
      condition = (
        startswith(local.ingestion_public_pem, "-----BEGIN PUBLIC KEY-----") &&
        endswith(local.ingestion_public_pem, "-----END PUBLIC KEY-----") &&
        can(regex("^[A-Za-z0-9+/]+={0,2}$", local.ingestion_public_key))
      )
      error_message = "Expected a PEM public key in ingestion_key.pub."
    }
  }
}

resource "snowflake_grant_account_role" "ingestion_to_user" {
  provider = snowflake.useradmin

  role_name = snowflake_account_role.application["CDEBITE_INGESTION_ROLE"].name
  user_name = snowflake_service_user.ingestion.name
}
