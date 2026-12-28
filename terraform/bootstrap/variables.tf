variable "aws_region" {
  description = "AWS region for the Terraform state bucket"
  type        = string
}

variable "state_bucket_name" {
  description = "Globally unique name of the Terraform state bucket"
  type        = string
}
