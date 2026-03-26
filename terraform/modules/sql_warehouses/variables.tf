variable "region" {
  description = "Azure region"
  type        = string
}

variable "is_active" {
  description = "Whether this is the active workspace"
  type        = bool
}

variable "warehouse_type" {
  description = "SQL Warehouse type: SERVERLESS (primary/Central India) or PRO (DR/South India)"
  type        = string
  default     = "PRO"
  validation {
    condition     = contains(["SERVERLESS", "PRO", "CLASSIC"], var.warehouse_type)
    error_message = "warehouse_type must be SERVERLESS, PRO, or CLASSIC."
  }
}

variable "create_warehouse" {
  description = "Whether to create the SQL warehouse. Set false for passive DR workspaces to avoid VM capacity timeouts."
  type        = bool
  default     = true
}

variable "tags" {
  description = "Tags to apply to resources"
  type        = map(string)
  default     = {}
}
