output "aws_account_id" {
  value = data.aws_caller_identity.current.account_id
}

output "raw_bucket_name" {
  description = "Raw data lake bucket (extractors write here)."
  value       = aws_s3_bucket.raw.id
}

output "raw_bucket_arn" {
  value = aws_s3_bucket.raw.arn
}