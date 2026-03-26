variable "region" {
  description = "Azure region"
  type        = string
}

variable "sp_client_id" {
  description = "CI/CD Service Principal client ID (application ID)"
  type        = string
  sensitive   = true
}

variable "instance_pool_id" {
  description = "Instance Pool ID for permission grants"
  type        = string
}

variable "cluster_policy_id" {
  description = "Cluster Policy ID for permission grants"
  type        = string
}

variable "sql_warehouse_id" {
  description = "SQL Warehouse ID for permission grants. Empty string skips warehouse permissions (passive DR workspace)."
  type        = string
  default     = ""
}

variable "admin_user" {
  description = "Email of the user to add as workspace admin"
  type        = string
}

variable "tags" {
  description = "Tags to apply to resources"
  type        = map(string)
  default     = {}
}
