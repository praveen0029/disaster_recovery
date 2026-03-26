variable "resource_group_name" {
  description = "Resource group name for Front Door resources"
  type        = string
}

variable "front_door_name" {
  description = "Name of the Azure Front Door profile"
  type        = string
  default     = "afd-databricks-dr"
}

variable "primary_workspace_url" {
  description = "Primary Databricks workspace URL (without https://)"
  type        = string
}

variable "secondary_workspace_url" {
  description = "Secondary Databricks workspace URL (without https://)"
  type        = string
}

variable "tags" {
  description = "Tags to apply to all resources"
  type        = map(string)
  default     = {}
}
