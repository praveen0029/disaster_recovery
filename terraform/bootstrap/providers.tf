terraform {
  required_version = ">= 1.5.0"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.90"
    }
  }
  # Intentionally using LOCAL state — this is the bootstrap that creates
  # the remote backend. Do not add an azurerm backend block here.
}

provider "azurerm" {
  features {}
  subscription_id = var.subscription_id
}
