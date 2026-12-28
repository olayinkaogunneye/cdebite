variable "aws_region" {
  description = "AWS region for the destination infrastructure"
  type        = string
}

variable "raw_bucket_name" {
  description = "Globally unique name of the CDEBite raw data bucket"
  type        = string
}
