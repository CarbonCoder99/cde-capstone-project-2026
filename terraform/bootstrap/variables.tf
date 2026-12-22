variable "aws_region" {
  description = "The AWS region to deploy resources in."
  type        = string
  default     = "eu-central-1"
}

variable "project" {
  description = "The suffix for the resources name."
  type        = string
  default     = "cdebite"
}