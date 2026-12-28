provider "snowflake" {
  authenticator = "SNOWFLAKE_JWT"
}


# Development and testing administration
provider "snowflake" {
  alias         = "nonprod"
  role          = "SYSADMIN"
  authenticator = "SNOWFLAKE_JWT"
  warehouse     = "CDEBITE_DEV_WH"
}
