terraform {
  backend "s3" {
    bucket       = ""
    region       = ""
    key          = "cdebite/aws/terraform.tfstate"
    encrypt      = true
    use_lockfile = true
  }
}
