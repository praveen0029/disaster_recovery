variable "databricks_account_id" {
  description = "Databricks account ID (found at accounts.azuredatabricks.net)"
  type        = string
  validation {
    condition     = can(regex("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", var.databricks_account_id))
    error_message = "databricks_account_id must be a valid UUID."
  }
}

variable "admin_user" {
  description = "Email of the user to grant Databricks account admin access"
  type        = string
}

variable "subscription_id" {
  description = "Azure subscription ID where all resources will be deployed."
  type        = string

  validation {
    condition     = can(regex("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", var.subscription_id))
    error_message = "subscription_id must be a valid UUID (e.g. 03a3583d-2be9-4817-8891-9c20cce17316)."
  }
}

variable "tenant_id" {
  description = "Azure AD tenant ID."
  type        = string

  validation {
    condition     = can(regex("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", var.tenant_id))
    error_message = "tenant_id must be a valid UUID."
  }
}

# ── Service Principal Names ───────────────────────────────────────────────────

variable "primary_sp_name" {
  description = "Display name for the primary (Central India) CI/CD Service Principal."
  type        = string
  default     = "sp-databricks-primary-cicd"

  validation {
    condition     = length(var.primary_sp_name) >= 4 && length(var.primary_sp_name) <= 120
    error_message = "SP name must be between 4 and 120 characters."
  }
}

variable "secondary_sp_name" {
  description = "Display name for the secondary (South India DR) CI/CD Service Principal."
  type        = string
  default     = "sp-databricks-secondary-cicd"

  validation {
    condition     = length(var.secondary_sp_name) >= 4 && length(var.secondary_sp_name) <= 120
    error_message = "SP name must be between 4 and 120 characters."
  }
}

# ── SP Secret Expiry ──────────────────────────────────────────────────────────

variable "sp_secret_expiry_days" {
  description = <<-EOT
    Number of days before the SP client secrets expire.
    Default is 730 (2 years). Max allowed by most Azure AD policies is 730.
    Set a reminder to rotate before expiry — expired secrets will break all deployments.
  EOT
  type        = number
  default     = 730

  validation {
    condition     = var.sp_secret_expiry_days >= 30 && var.sp_secret_expiry_days <= 730
    error_message = "sp_secret_expiry_days must be between 30 and 730."
  }
}

# ── Role Assignment Scope ─────────────────────────────────────────────────────

variable "role_assignment_scope" {
  description = <<-EOT
    Scope at which to assign Contributor and User Access Administrator roles to the SPs.
    Default: subscription scope (required for first-time deployment when resource groups don't exist yet).
    After initial deployment, you can narrow this to specific resource group scopes.

    Examples:
      /subscriptions/<sub-id>
      /subscriptions/<sub-id>/resourceGroups/databricks_rg
  EOT
  type    = string
  default = ""  # Empty = subscription scope, computed in main.tf
}
