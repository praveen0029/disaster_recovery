variable "region" {
  description = "Azure region"
  type        = string
}

variable "is_active" {
  description = "Whether this is the active workspace (affects pool min_idle and cluster state)"
  type        = bool
}

variable "node_type_id" {
  description = "VM node type for clusters and instance pool"
  type        = string
  default     = "Standard_DS3_v2"
}

variable "tags" {
  description = "Tags to apply to resources"
  type        = map(string)
  default     = {}
}
