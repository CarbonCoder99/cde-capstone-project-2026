variable "snowflake_organization_name" {
  description = "Snowflake organization name (first part of the account identifier)."
  type        = string
}

variable "snowflake_account_name" {
  description = "Snowflake account name (second part of the account identifier)."
  type        = string
}

variable "snowflake_user" {
  description = "Service user Terraform logs in as."
  type        = string
  default     = "TERRAFORM_SVC"
}

variable "snowflake_private_key_path" {
  description = "Path to the PKCS8 private key for the service user. Never commit this file."
  type        = string
  default     = "~/.snowflake/tf_key.p8"
}

variable "airflow_rsa_public_key" {
  description = "Public key (body only, no header lines) for the Airflow/dbt service user."
  type        = string
}