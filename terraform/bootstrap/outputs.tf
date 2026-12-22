output "state_bucket_name" {
  description = "Put this in terraform/backend.hcl as the backend bucket."
  value       = aws_s3_bucket.terraform_state.id
}

output "aws_account_id" {
  value = data.aws_caller_identity.current.account_id
}