resource "snowflake_schema" "application" {
  for_each = {
    RAW               = "Ingested source records"
    CONTROL           = "Ingestion audit and operational metadata"
    DEV_STAGING       = "Development staging models"
    DEV_INTERMEDIATE  = "Development intermediate models"
    DEV_MARTS         = "Development analytical marts"
    TEST_STAGING      = "Test staging models"
    TEST_INTERMEDIATE = "Test intermediate models"
    TEST_MARTS        = "Test analytical marts"
    PROD_STAGING      = "Production staging models"
    PROD_INTERMEDIATE = "Production intermediate models"
    PROD_MARTS        = "Production analytical marts"
  }

  database            = snowflake_database.cdebite.name
  name                = each.key
  comment             = each.value
  with_managed_access = each.key == "RAW" ? "true" : "false"
}
