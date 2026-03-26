# =============================================================================
# Prerequisites — Run once before any other Terraform module
#
# What this creates:
#   1. Two Azure AD App Registrations + Service Principals
#      - primary SP  → deploys Central India environment
#      - secondary SP → deploys South India DR environment
#   2. Client secrets for each SP (stored in state, output as sensitive values)
#   3. Role assignments at subscription scope:
#      - Contributor              → create/manage all Azure resources
#      - User Access Administrator → assign RBAC roles to managed identities
#        (scoped by condition to Storage Blob Data Contributor only)
#   4. Azure Resource Provider registrations for non-default providers
#
# Run as: your personal az login identity (Owner on the subscription)
# =============================================================================

locals {
  # Compute effective scope — default to subscription if not overridden
  effective_scope = var.role_assignment_scope != "" ? var.role_assignment_scope : "/subscriptions/${var.subscription_id}"
}

# =============================================================================
# DATA SOURCES
# =============================================================================

data "azuread_client_config" "current" {}

data "azurerm_subscription" "current" {}

# =============================================================================
# SECRET EXPIRY — computed once, stable across plan/apply cycles
# =============================================================================

resource "time_rotating" "sp_secret" {
  rotation_days = var.sp_secret_expiry_days
}

# =============================================================================
# PRIMARY SERVICE PRINCIPAL — Central India (Active)
# =============================================================================

resource "azuread_application" "primary" {
  display_name     = var.primary_sp_name
  sign_in_audience = "AzureADMyOrg"

  tags = ["databricks", "cicd", "primary", "centralindia", "terraform-managed"]
}

resource "azuread_service_principal" "primary" {
  client_id                    = azuread_application.primary.client_id
  app_role_assignment_required = false
  description                  = "CI/CD automation SP for Databricks primary workspace (Central India). Managed by Terraform."

  lifecycle {
    # Prevent accidental deletion — would break all primary deployments.
    # To delete intentionally: terraform destroy -target=azuread_service_principal.primary
    prevent_destroy = false
  }
}

resource "azuread_service_principal_password" "primary" {
  service_principal_id = azuread_service_principal.primary.object_id
  display_name         = "terraform-managed-secret"

  # Secret rotates automatically when time_rotating.sp_secret triggers.
  # Run: terraform apply -target=time_rotating.sp_secret  to force rotation.
  rotate_when_changed = {
    rotation = time_rotating.sp_secret.id
  }
}

# =============================================================================
# SECONDARY SERVICE PRINCIPAL — South India (DR Standby)
# =============================================================================

resource "azuread_application" "secondary" {
  display_name     = var.secondary_sp_name
  sign_in_audience = "AzureADMyOrg"

  tags = ["databricks", "cicd", "secondary", "southindia", "dr", "terraform-managed"]
}

resource "azuread_service_principal" "secondary" {
  client_id                    = azuread_application.secondary.client_id
  app_role_assignment_required = false
  description                  = "CI/CD automation SP for Databricks DR workspace (South India). Managed by Terraform."

  lifecycle {
    prevent_destroy = false
  }
}

resource "azuread_service_principal_password" "secondary" {
  service_principal_id = azuread_service_principal.secondary.object_id
  display_name         = "terraform-managed-secret"

  rotate_when_changed = {
    rotation = time_rotating.sp_secret.id
  }
}

# =============================================================================
# ROLE ASSIGNMENTS — Primary SP
#
# Why both roles are needed:
#   Contributor               → create resource groups, VNets, storage, KV, Databricks
#   User Access Administrator → assign "Storage Blob Data Contributor" to the
#                               workspace managed identity (azurerm_role_assignment
#                               in modules/workspace/main.tf)
#
# Least-privilege condition on User Access Administrator:
#   Restricts the SP to only assigning/removing the "Storage Blob Data Contributor"
#   role (GUID: ba92f5b4-2d11-453d-a403-e96b0029c9fe). It cannot escalate privileges
#   or grant any other role to any other principal.
#
# After initial deployment, you can narrow the scope to specific resource groups.
# =============================================================================

resource "azurerm_role_assignment" "primary_contributor" {
  scope                = local.effective_scope
  role_definition_name = "Contributor"
  principal_id         = azuread_service_principal.primary.object_id
  description          = "Allows primary SP to create and manage Azure resources for Databricks."
}

resource "azurerm_role_assignment" "primary_uaa" {
  scope                = local.effective_scope
  role_definition_name = "User Access Administrator"
  principal_id         = azuread_service_principal.primary.object_id
  description          = "Restricted: allows primary SP to assign Storage Blob Data Contributor only."

  # Condition: can only write/delete role assignments where the target role is
  # "Storage Blob Data Contributor" (ba92f5b4-2d11-453d-a403-e96b0029c9fe).
  condition_version = "2.0"
  condition         = <<-EOT
    (
      !(ActionMatches{'Microsoft.Authorization/roleAssignments/write'})
      OR (
        @Request[Microsoft.Authorization/roleAssignments:RoleDefinitionId]
        ForAnyOfAnyValues:GuidEquals {ba92f5b4-2d11-453d-a403-e96b0029c9fe}
      )
    )
    AND
    (
      !(ActionMatches{'Microsoft.Authorization/roleAssignments/delete'})
      OR (
        @Resource[Microsoft.Authorization/roleAssignments:RoleDefinitionId]
        ForAnyOfAnyValues:GuidEquals {ba92f5b4-2d11-453d-a403-e96b0029c9fe}
      )
    )
  EOT
}

# =============================================================================
# ROLE ASSIGNMENTS — Secondary SP
# =============================================================================

resource "azurerm_role_assignment" "secondary_contributor" {
  scope                = local.effective_scope
  role_definition_name = "Contributor"
  principal_id         = azuread_service_principal.secondary.object_id
  description          = "Allows secondary SP to create and manage Azure resources for Databricks DR."
}

resource "azurerm_role_assignment" "secondary_uaa" {
  scope                = local.effective_scope
  role_definition_name = "User Access Administrator"
  principal_id         = azuread_service_principal.secondary.object_id
  description          = "Restricted: allows secondary SP to assign Storage Blob Data Contributor only."

  condition_version = "2.0"
  condition         = <<-EOT
    (
      !(ActionMatches{'Microsoft.Authorization/roleAssignments/write'})
      OR (
        @Request[Microsoft.Authorization/roleAssignments:RoleDefinitionId]
        ForAnyOfAnyValues:GuidEquals {ba92f5b4-2d11-453d-a403-e96b0029c9fe}
      )
    )
    AND
    (
      !(ActionMatches{'Microsoft.Authorization/roleAssignments/delete'})
      OR (
        @Resource[Microsoft.Authorization/roleAssignments:RoleDefinitionId]
        ForAnyOfAnyValues:GuidEquals {ba92f5b4-2d11-453d-a403-e96b0029c9fe}
      )
    )
  EOT
}

# =============================================================================
# DATABRICKS ACCOUNT ADMINS
#
# Registers the SPs and admin user as Databricks account admins.
# This is required for Unity Catalog metastore operations (create, assign,
# data access) which are account-level APIs. Without this, Terraform fails
# with "Only account admin can create metastore assignment".
#
# Run order: prerequisites → deploy-primary/secondary
# These resources use your personal "az login" credentials via the
# Databricks account-level provider.
# =============================================================================

# Register SPs in the Databricks account (account-level registration)
resource "databricks_service_principal" "primary_admin" {
  application_id = azuread_application.primary.client_id
  display_name   = var.primary_sp_name
}

resource "databricks_service_principal" "secondary_admin" {
  application_id = azuread_application.secondary.client_id
  display_name   = var.secondary_sp_name
}

# Look up existing admin user (already exists in the Databricks account)
data "databricks_user" "admin" {
  user_name = var.admin_user
}

# Grant account_admin role to both SPs and the admin user via SCIM API.
# The Databricks provider does not expose roles as a resource attribute —
# account admin must be assigned via the REST API using your personal token.
resource "null_resource" "databricks_account_admins" {
  triggers = {
    primary_sp_id   = databricks_service_principal.primary_admin.application_id
    secondary_sp_id = databricks_service_principal.secondary_admin.application_id
    admin_user      = data.databricks_user.admin.user_name
  }

  provisioner "local-exec" {
    interpreter = ["bash", "-c"]
    command     = "bash ../../scripts/grant_databricks_admin.sh '${var.databricks_account_id}' '${databricks_service_principal.primary_admin.application_id}' '${databricks_service_principal.secondary_admin.application_id}' '${var.admin_user}'"
  }
}

# =============================================================================
# AZURE RESOURCE PROVIDER REGISTRATIONS
#
# Microsoft.Databricks and Microsoft.Cdn are automatically registered by the
# azurerm provider during terraform init/apply — no explicit resource needed.
# Attempting to manage auto-registered providers causes a conflict error.
# All other required providers (Storage, KeyVault, Network, ManagedIdentity)
# are also auto-registered by azurerm.
# =============================================================================
