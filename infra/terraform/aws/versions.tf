terraform {
  required_version = ">= 1.9"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.74"
    }
  }

  # A real deployment keeps state in S3 with native locking (Terraform >= 1.10), one key per region:
  # backend "s3" {
  #   bucket       = "<state bucket>"
  #   key          = "pulse/national/ap-south-1.tfstate"
  #   region       = "ap-south-1"
  #   use_lockfile = true
  #   encrypt      = true
  # }
}
