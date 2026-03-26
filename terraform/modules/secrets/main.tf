#
# Secrets Module
# Azure Key Vault with AKV-backed Databricks secret scope
# IMPORTANT: Databricks secrets cannot be exported - use AKV-backed scopes only
#

terraform {
  required_providers {
    azurerm = {
      source = "hashicorp/azurerm"
    }
    databricks = {
      source = "databricks/databricks"
    }
  }
}

data "azurerm_client_config" "current" {}

#
# Azure Key Vault - with soft delete, purge protection for compliance
#

resource "azurerm_key_vault" "this" {
  name                        = var.keyvault_name
  location                    = var.region
  resource_group_name         = var.resource_group_name
  tenant_id                   = var.tenant_id
  sku_name                    = "premium"  # Premium for HSM-backed keys ( compliance)
  soft_delete_retention_days  = 90
  purge_protection_enabled    = true  # Required for  compliance
  enable_rbac_authorization   = false  # Using access policies for Databricks compatibility

  # Network ACL intentionally omitted (default = Allow).
  # Same reason as ADLS: Terraform's Key Vault data-plane calls (secret CRUD)
  # are blocked by Deny-default ACLs even with AzureServices bypass.
  # Security is enforced by access policies + purge protection + soft delete.

  tags = var.tags
}

#
# Key Vault Access Policies
#

# Access policy for Terraform deployment SP
resource "azurerm_key_vault_access_policy" "terraform" {
  key_vault_id = azurerm_key_vault.this.id
  tenant_id    = var.tenant_id
  object_id    = data.azurerm_client_config.current.object_id

  key_permissions = [
    "Create", "Delete", "Get", "Import", "List", "Recover", "Restore", "Update", "Purge"
  ]

  secret_permissions = [
    "Backup", "Delete", "Get", "List", "Purge", "Recover", "Restore", "Set"
  ]

  certificate_permissions = [
    "Create", "Delete", "Get", "Import", "List", "Recover", "Restore", "Update"
  ]
}

# NOTE: No separate access policy for the Databricks SP.
# The `terraform` access policy above uses data.azurerm_client_config.current.object_id
# which resolves to the deploying SP's Object ID (not its Client/App ID — those differ).
# var.sp_client_id is the App ID, NOT the Object ID — passing it as object_id would
# silently attach the policy to the wrong or non-existent principal.
# The `terraform` policy already grants full secret permissions to the deploying SP.

# Access policy for Databricks Managed Identity
resource "azurerm_key_vault_access_policy" "managed_identity" {
  key_vault_id = azurerm_key_vault.this.id
  tenant_id    = var.tenant_id
  object_id    = var.managed_identity_id

  secret_permissions = [
    "Get", "List"
  ]
}

#
# Key Vault Secrets
# NOTE: Values are placeholders - actual values set via CI/CD pipeline
# Secrets cannot be exported from Databricks; AKV is the source of truth
#

resource "azurerm_key_vault_secret" "adls_connection_string" {
  name         = "adls-connection-string"
  value        = "PLACEHOLDER_SET_VIA_CICD"
  key_vault_id = azurerm_key_vault.this.id
  content_type = "connection-string"

  tags = merge(var.tags, {
    "secret_type" = "connection-string"
    "service"     = "adls"
  })

  lifecycle {
    ignore_changes = [value]  # Don't overwrite if already set
  }

  depends_on = [azurerm_key_vault_access_policy.terraform]
}

resource "azurerm_key_vault_secret" "sql_server_endpoint" {
  name         = "sql-server-endpoint"
  value        = "PLACEHOLDER_SET_VIA_CICD"
  key_vault_id = azurerm_key_vault.this.id
  content_type = "endpoint"

  tags = merge(var.tags, {
    "secret_type" = "endpoint"
    "service"     = "sql-server"
  })

  lifecycle {
    ignore_changes = [value]
  }

  depends_on = [azurerm_key_vault_access_policy.terraform]
}

resource "azurerm_key_vault_secret" "databricks_pat_primary" {
  name         = "databricks-pat-primary"
  value        = "PLACEHOLDER_SET_VIA_CICD"
  key_vault_id = azurerm_key_vault.this.id
  content_type = "pat-token"

  tags = merge(var.tags, {
    "secret_type" = "pat-token"
    "service"     = "databricks"
    "workspace"   = "primary"
  })

  lifecycle {
    ignore_changes = [value]
  }

  depends_on = [azurerm_key_vault_access_policy.terraform]
}

resource "azurerm_key_vault_secret" "databricks_pat_secondary" {
  name         = "databricks-pat-secondary"
  value        = "PLACEHOLDER_SET_VIA_CICD"
  key_vault_id = azurerm_key_vault.this.id
  content_type = "pat-token"

  tags = merge(var.tags, {
    "secret_type" = "pat-token"
    "service"     = "databricks"
    "workspace"   = "secondary"
  })

  lifecycle {
    ignore_changes = [value]
  }

  depends_on = [azurerm_key_vault_access_policy.terraform]
}

#
# Databricks Secret Scope backed by Azure Key Vault
# AKV-backed scope: Databricks cannot export secrets, AKV is the source of truth
#

resource "databricks_secret_scope" "akv" {
  name = "akv-${var.region}"

  keyvault_metadata {
    resource_id = azurerm_key_vault.this.id
    dns_name    = azurerm_key_vault.this.vault_uri
  }

  depends_on = [
    azurerm_key_vault_access_policy.terraform,
    azurerm_key_vault_access_policy.managed_identity
  ]
}
