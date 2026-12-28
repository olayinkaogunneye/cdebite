terraform {
  backend "s3" {
    bucket       = ""
    region       = ""
    key          = "cdebite/snowflake/terraform.tfstate"
    encrypt      = true
    use_lockfile = true
  }
}
