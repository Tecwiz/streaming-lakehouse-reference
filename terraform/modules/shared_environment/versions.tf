terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.40"
    }
    confluent = {
      source  = "confluentinc/confluent"
      version = ">= 2.25"
    }
  }
}
