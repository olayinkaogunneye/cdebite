resource "snowflake_account_role" "application" {
  provider = snowflake.useradmin

  for_each = {
    CDEBITE_INGESTION_ROLE = "Load raw data and maintain ingestion audit records"
    CDEBITE_DEV_ROLE       = "Build development transformation models"
    CDEBITE_TEST_ROLE      = "Validate candidate transformation models"
    CDEBITE_PROD_ROLE      = "Build production transformation models"
  }

  name    = each.key
  comment = each.value
}
