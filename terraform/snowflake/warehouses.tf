resource "snowflake_warehouse" "dev" {
  name                = "CDEBITE_DEV_WH"
  warehouse_type      = "STANDARD"
  warehouse_size      = "XSMALL"
  auto_suspend        = 60
  auto_resume         = "true"
  initially_suspended = true
  comment             = "Compute for CDEBite development and testing"
}

resource "snowflake_warehouse" "prod" {
  name                = "CDEBITE_PROD_WH"
  warehouse_type      = "STANDARD"
  warehouse_size      = "XSMALL"
  auto_suspend        = 60
  auto_resume         = "true"
  initially_suspended = true
  comment             = "Compute for CDEBite production workloads"
}
