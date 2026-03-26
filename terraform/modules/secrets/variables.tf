variable "resource_group_name" {
  description = "Azure Resource Group name"
  type        = string
}

variable "region" {
  description = "Azure region"
  type        = string
}

variable "keyvault_name" {
  description = "Name of the Azure Key Vault"
  type        = string
}

variable "tenant_id" {
  description = "Azure Active Directory Tenant ID"
  type        = string
}

variable "sp_client_id" {
  description = "Service Principal Object ID for Key Vault access policy"
  type        = string
  sensitive   = true
}

variable "managed_identity_id" {
  description = "Managed Identity principal ID for Key Vault access policy"
  type        = string
}

variable "workspace_url" {
  description = "Databricks workspace URL for secret scope configuration"
  type        = string
}

variable "tags" {
  description = "Tags to apply to all resources"
  type        = map(string)
  default     = {}
}
