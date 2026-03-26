variable "subscription_id" {
  description = "Azure Subscription ID"
  type        = string
}

variable "tenant_id" {
  description = "Azure Active Directory Tenant ID"
  type        = string
}

variable "sp_client_id" {
  description = "Service Principal Client ID"
  type        = string
  sensitive   = true
}

variable "primary_workspace_url" {
  description = "Primary Databricks workspace URL (Central India)"
  type        = string
}

variable "secondary_workspace_url" {
  description = "Secondary Databricks workspace URL (South India)"
  type        = string
}

variable "resource_group_name" {
  description = "Shared resource group for global resources"
  type        = string
  default     = "databricks-shared-rg"
}

variable "region" {
  description = "Region for shared resources (Front Door is global)"
  type        = string
  default     = "centralindia"
}

variable "front_door_name" {
  description = "Name for the Azure Front Door profile"
  type        = string
  default     = "afd-databricks-dr"
}

variable "primary_keyvault_name" {
  description = "Primary Key Vault name"
  type        = string
}

variable "secondary_keyvault_name" {
  description = "Secondary Key Vault name"
  type        = string
}

variable "primary_keyvault_id" {
  description = "Primary Key Vault resource ID"
  type        = string
}

variable "secondary_keyvault_id" {
  description = "Secondary Key Vault resource ID"
  type        = string
}

variable "tags" {
  description = "Tags to apply to all shared resources"
  type        = map(string)
  default = {
    environment = "production"
    managed_by  = "terraform"
    component   = "shared"
    compliance  = ""
  }
}
