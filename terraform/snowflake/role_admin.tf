variable "role_admin_private_key" {
  type      = string
  sensitive = true
  ephemeral = true
}

variable "role_admin_private_key_passphrase" {
  type      = string
  sensitive = true
  ephemeral = true
}

provider "snowflake" {
  alias                  = "useradmin"
  role                   = "USERADMIN"
  authenticator          = "SNOWFLAKE_JWT"
  private_key            = var.role_admin_private_key
  private_key_passphrase = var.role_admin_private_key_passphrase
}
