terraform {
  required_version = ">= 1.6"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 5.16"
    }
  }
}

# Signs in through the Azure CLI (`az login`). The subscription is the CLI's default one,
# so no subscription ID is written into any file.
provider "azurerm" {
  features {}
}
