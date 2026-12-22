variable "aws_region" {
  description = "AWS region for all resources (same region as the source bucket)."
  type        = string
  default     = "eu-central-1"
}

variable "project" {
  description = "Short project name used as a prefix for resource names."
  type        = string
  default     = "cdebite"
}

variable "environment" {
  description = "Environment label used in tags."
  type        = string
  default     = "prod"
}

