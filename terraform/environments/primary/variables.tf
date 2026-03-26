variable "subscription_id" {
  description = "Azure Subscription ID"
  type        = string
}

variable "tenant_id" {
  description = "Azure Active Directory Tenant ID"
  type        = string
}

variable "sp_client_id" {
  description = "Service Principal Client ID for Terraform and Databricks provider"
  type        = string
  sensitive   = true
}

variable "sp_client_secret" {
  description = "Service Principal Client Secret"
  type        = string
  sensitive   = true
}

variable "region" {
  description = "Azure region for deployment"
  type        = string
}

variable "is_active" {
  description = "Whether this workspace is the active (primary) workspace"
  type        = bool
  default     = true
}

variable "warehouse_type" {
  description = "SQL Warehouse type: SERVERLESS or PRO"
  type        = string
  default     = "PRO"
  validation {
    condition     = contains(["SERVERLESS", "PRO", "CLASSIC"], var.warehouse_type)
    error_message = "warehouse_type must be SERVERLESS, PRO, or CLASSIC."
  }
}

variable "node_type_id" {
  description = "VM size for Databricks clusters"
  type        = string
  default     = "Standard_DS3_v2"
}

variable "vnet_address_space" {
  description = "CIDR block for the VNet"
  type        = string
  default     = "10.0.0.0/16"
}

variable "private_subnet_cidr" {
  description = "CIDR block for private subnet (Databricks-delegated)"
  type        = string
  default     = "10.0.1.0/24"
}

variable "public_subnet_cidr" {
  description = "CIDR block for public subnet (Databricks-delegated)"
  type        = string
  default     = "10.0.2.0/24"
}

variable "pe_subnet_cidr" {
  description = "CIDR block for the dedicated private endpoint subnet (no Databricks delegation)"
  type        = string
  default     = "10.0.3.0/24"
}

variable "workspace_name" {
  description = "Name of the Databricks workspace"
  type        = string
}

variable "resource_group_name" {
  description = "Name of the Azure Resource Group"
  type        = string
}

variable "adls_account_name" {
  description = "Name of the ADLS Gen2 storage account"
  type        = string
}

variable "keyvault_name" {
  description = "Name of the Azure Key Vault"
  type        = string
}

variable "databricks_account_id" {
  description = "Databricks account ID (found at accounts.azuredatabricks.net)"
  type        = string
}

variable "metastore_name" {
  description = "Name of the Unity Catalog metastore"
  type        = string
}

variable "metastore_id" {
  description = "ID of an existing metastore to reuse. Leave empty to create a new one."
  type        = string
  default     = ""
}

variable "admin_user" {
  description = "Email of the user to grant metastore admin and workspace admin access"
  type        = string
}

variable "tags" {
  description = "Tags to apply to all resources"
  type        = map(string)
  default     = {}
}

variable "log_analytics_workspace_id" {
  description = "Log Analytics Workspace ID for monitoring"
  type        = string
  default     = ""
}

variable "databricks_workspace_url" {
  description = "Databricks workspace URL (used during import before workspace is in state)"
  type        = string
  default     = ""
}

variable "databricks_workspace_resource_id" {
  description = "Databricks workspace Azure resource ID (used during import before workspace is in state)"
  type        = string
  default     = ""
}
