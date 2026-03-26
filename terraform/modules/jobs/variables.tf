variable "region" {
  description = "Azure region"
  type        = string
}

variable "is_active" {
  description = "Whether this is the active workspace"
  type        = bool
}

variable "instance_pool_id" {
  description = "Instance Pool ID for job clusters"
  type        = string
}

variable "node_type_id" {
  description = "VM node type for job clusters"
  type        = string
  default     = "Standard_DS3_v2"
}

variable "tags" {
  description = "Tags to apply to resources"
  type        = map(string)
  default     = {}
}
