terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }

  backend "s3" {
    # bucket         = aws_s3_bucket.terraform_state.id
    # key            = "terraform.tfstate"
    # region         = var.aws_region
    # dynamodb_table = "${var.project}-terraform-state-lock-${data.aws_caller_identity.current.account_id}-waziri"
    # encrypt        = true
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project   = var.project
      ManagedBy = "Engineer Waziri"
      Team      = "CoreDataEngineers"
    }
  }
}