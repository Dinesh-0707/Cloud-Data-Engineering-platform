terraform {
  required_version = ">= 1.6"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.80"
    }
    time = {
      source  = "hashicorp/time"
      version = "~> 0.12"
    }
  }

  # Remote state: create the bucket/table once, then uncomment.
  # backend "s3" {
  #   bucket         = "my-tf-state"
  #   key            = "nyc-mobility/terraform.tfstate"
  #   region         = "us-east-1"
  #   dynamodb_table = "terraform-locks"
  #   encrypt        = true
  # }
}

provider "aws" {
  region = var.aws_region

  # Every AWS resource carries the cost-allocation tag used by the cost monitor.
  default_tags {
    tags = local.tags
  }
}

# Workspace-level provider: DATABRICKS_HOST / DATABRICKS_TOKEN (or OAuth) from env.
provider "databricks" {
  host = var.databricks_host
}
