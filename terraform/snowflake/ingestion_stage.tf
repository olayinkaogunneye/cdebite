resource "snowflake_stage_internal" "ingest" {
  name     = "CDEBITE_INGEST_STAGE"
  database = snowflake_database.cdebite.name
  schema   = snowflake_schema.application["RAW"].name
  comment  = "Temporary landing area for verified CDEBite Parquet batches"

  file_format {
    parquet {
      use_logical_type = "true"
    }
  }
}

resource "snowflake_grant_privileges_to_account_role" "ingestion_stage" {
  account_role_name = "CDEBITE_INGESTION_ROLE"
  privileges        = ["READ", "WRITE"]

  on_schema_object {
    object_type = "STAGE"
    object_name = snowflake_stage_internal.ingest.fully_qualified_name
  }
}
