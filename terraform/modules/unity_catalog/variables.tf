variable "metastore_name" {
  description = "Name of the Unity Catalog metastore (one per region)"
  type        = string
}

variable "metastore_id" {
  description = "ID of an existing metastore to reuse. Leave empty to create a new one. Azure limits 1 metastore per region."
  type        = string
  default     = ""
}

variable "region" {
  description = "Azure region - must match metastore region"
  type        = string
}

variable "adls_account_name" {
  description = "ADLS Gen2 storage account for metastore root"
  type        = string
}

variable "access_connector_id" {
  description = "Databricks Access Connector resource ID for metastore data access"
  type        = string
}

variable "managed_identity_id" {
  description = "ARM resource ID of the UserAssigned managed identity attached to the access connector"
  type        = string
}

variable "workspace_id" {
  description = "Databricks workspace numeric ID for metastore assignment"
  type        = string
}

variable "admin_user" {
  description = "Email of the user to set as metastore owner (Unity Catalog admin)"
  type        = string
}

variable "tags" {
  description = "Tags to apply to resources"
  type        = map(string)
  default     = {}
}
