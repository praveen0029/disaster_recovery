#
# Shared Infrastructure
# Front Door for global traffic routing, shared Key Vault policies
#

resource "azurerm_resource_group" "shared" {
  name     = var.resource_group_name
  location = var.region
  tags     = var.tags
}

module "front_door" {
  source = "../modules/front_door"

  resource_group_name     = azurerm_resource_group.shared.name
  front_door_name         = var.front_door_name
  primary_workspace_url   = var.primary_workspace_url
  secondary_workspace_url = var.secondary_workspace_url
  tags                    = var.tags
}

#
# Shared Key Vault Access Policies
# Cross-workspace access for DR operations
#

# Access policy allowing DR operations SP to read from both Key Vaults
resource "azurerm_key_vault_access_policy" "dr_operator_primary" {
  key_vault_id = var.primary_keyvault_id
  tenant_id    = var.tenant_id
  object_id    = var.sp_client_id

  secret_permissions = [
    "Get",
    "List",
  ]
}

resource "azurerm_key_vault_access_policy" "dr_operator_secondary" {
  key_vault_id = var.secondary_keyvault_id
  tenant_id    = var.tenant_id
  object_id    = var.sp_client_id

  secret_permissions = [
    "Get",
    "List",
    "Set",
  ]
}
