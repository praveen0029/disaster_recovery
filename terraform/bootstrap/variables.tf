variable "subscription_id" {
  description = "Azure subscription ID"
  type        = string
}

variable "resource_group_name" {
  description = "Name of the resource group for Terraform state"
  type        = string
  default     = "tfstate-rg"
}

variable "storage_account_name" {
  description = "Name of the storage account for Terraform state (must be globally unique, 3-24 lowercase alphanumeric)"
  type        = string
  default     = "tfstatedbdr"
}

variable "container_name" {
  description = "Name of the blob container for Terraform state"
  type        = string
  default     = "tfstate"
}

variable "location" {
  description = "Azure region for the state storage resources"
  type        = string
  default     = "centralindia"
}
