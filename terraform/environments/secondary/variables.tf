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
  description = "Whether this workspace is the active (primary) workspace. Set to false in DR state."
  type        = bool
  default     = false
}

variable "warehouse_type" {
  description = "SQL Warehouse type: PRO or CLASSIC (South India does NOT support SERVERLESS)"
  type        = string
  default     = "PRO"
  validation {
    condition     = contains(["PRO", "CLASSIC"], var.warehouse_type)
    error_message = "South India does not support SERVERLESS warehouses. Use PRO or CLASSIC."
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
  default     = "10.1.0.0/16"
}

variable "private_subnet_cidr" {
  description = "CIDR block for private subnet (Databricks-delegated)"
  type        = string
  default     = "10.1.1.0/24"
}

variable "public_subnet_cidr" {
  description = "CIDR block for public subnet (Databricks-delegated)"
  type        = string
  default     = "10.1.2.0/24"
}

variable "pe_subnet_cidr" {
  description = "CIDR block for the dedicated private endpoint subnet (no Databricks delegation)"
  type        = string
  default     = "10.1.3.0/24"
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

variable "metastore_name" {
  description = "Name of the Unity Catalog metastore (separate metastore per region)"
  type        = string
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

variable "databricks_account_id" {
  description = "Databricks account ID (from accounts.azuredatabricks.net)"
  type        = string
}

variable "metastore_id" {
  description = "ID of an existing metastore to reuse. Leave empty to create a new one. Azure limits 1 metastore per region."
  type        = string
  default     = ""
}
