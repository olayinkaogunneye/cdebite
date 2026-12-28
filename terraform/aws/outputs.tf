output "raw_bucket_name" {
  description = "Name of the CDEBite raw data bucket"
  value       = aws_s3_bucket.raw_data.id
}

output "raw_bucket_arn" {
  description = "ARN of the CDEBite raw data bucket"
  value       = aws_s3_bucket.raw_data.arn
}

output "aws_region" {
  description = "AWS region of the destination infrastructure"
  value       = var.aws_region
}
