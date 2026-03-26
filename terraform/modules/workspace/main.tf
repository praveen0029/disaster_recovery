#
# Workspace Module
# Databricks workspace with ADLS Gen2, managed identity, access connector
#
# BUG FIXED: Resource Group is no longer created here.
# It is created at the environment level (primary/main.tf, secondary/main.tf)
# and passed in as var.resource_group_name + var.region.
# Creating the RG here caused a circular dependency: networking used a data source
# to look up the RG, which Terraform resolved in parallel — failing because the
# RG didn't exist yet when networking started.
#

#
# ADLS Gen2 Storage Account
#

resource "azurerm_storage_account" "adls" {
  name                            = var.adls_account_name
  resource_group_name             = var.resource_group_name
  location                        = var.region
  account_tier                    = "Standard"
  account_replication_type        = "GRS"  # Geo-redundant for DR
  account_kind                    = "StorageV2"
  is_hns_enabled                  = true   # Hierarchical namespace = ADLS Gen2
  https_traffic_only_enabled      = true
  min_tls_version                 = "TLS1_2"
  allow_nested_items_to_be_public = false
  shared_access_key_enabled       = true   # Required for some Databricks operations

  blob_properties {
    versioning_enabled       = false # Not supported when is_hns_enabled = true (ADLS Gen2)
    change_feed_enabled      = false # Not supported when is_hns_enabled = true (ADLS Gen2)
    last_access_time_enabled = true

    delete_retention_policy {
      days = 30
    }

    container_delete_retention_policy {
      days = 30
    }
  }

  # Network ACL intentionally omitted (default = Allow).
  # Reason: azurerm_storage_data_lake_gen2_filesystem uses the DFS data-plane
  # endpoint to create HNS containers. A Deny-default ACL blocks this even with
  # AzureServices bypass, causing 403. Security is enforced by:
  #   1. RBAC — only the managed identity + SP have Storage Blob Data roles
  #   2. allow_nested_items_to_be_public = false — no anonymous access
  #   3. https_traffic_only_enabled + TLS 1.2 minimum
  #   4. Unity Catalog — all access goes through the access connector identity
  # To add network ACLs post-deployment, use a separate azurerm_storage_account_network_rules
  # resource after all filesystems and role assignments are created.

  tags = var.tags
}

#
# ADLS Gen2 Filesystems (containers) — Medallion Architecture
#

# NOTE: properties block omitted intentionally.
# azurerm_storage_data_lake_gen2_filesystem requires property values to be
# Base64-encoded. Plain strings cause "400 HTTP header format" errors.
# These containers need no custom metadata for Databricks/Unity Catalog.

resource "azurerm_storage_data_lake_gen2_filesystem" "metastore" {
  name               = "metastore"
  storage_account_id = azurerm_storage_account.adls.id
}

resource "azurerm_storage_data_lake_gen2_filesystem" "bronze" {
  name               = "bronze"
  storage_account_id = azurerm_storage_account.adls.id
}

resource "azurerm_storage_data_lake_gen2_filesystem" "silver" {
  name               = "silver"
  storage_account_id = azurerm_storage_account.adls.id
}

resource "azurerm_storage_data_lake_gen2_filesystem" "gold" {
  name               = "gold"
  storage_account_id = azurerm_storage_account.adls.id
}

#
# User Assigned Managed Identity for Databricks Access Connector
#

resource "azurerm_user_assigned_identity" "databricks" {
  name                = "mi-${var.workspace_name}"
  resource_group_name = var.resource_group_name
  location            = var.region
  tags                = var.tags
}

#
# Role Assignments — Storage Blob Data Contributor on ADLS
#

resource "azurerm_role_assignment" "adls_contributor" {
  scope                = azurerm_storage_account.adls.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_user_assigned_identity.databricks.principal_id
}

# NOTE: No separate role assignment for the Access Connector resource itself.
# The connector uses the UserAssigned managed identity (azurerm_user_assigned_identity.databricks),
# which already has Storage Blob Data Contributor via azurerm_role_assignment.adls_contributor above.
# azurerm_databricks_access_connector with UserAssigned identity does NOT populate
# identity[0].principal_id — that field is only set for SystemAssigned identities.

#
# Databricks Access Connector
#

resource "azurerm_databricks_access_connector" "this" {
  name                = "adb-${var.region}-connector"
  resource_group_name = var.resource_group_name
  location            = var.region

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.databricks.id]
  }

  tags = var.tags
}

#
# Databricks Workspace — Premium SKU with VNet injection + Secure Cluster Connectivity
#
# References:
#   https://learn.microsoft.com/en-us/azure/databricks/dev-tools/terraform/azure-workspace
#   https://registry.terraform.io/providers/hashicorp/azurerm/latest/docs/resources/databricks_workspace
#

resource "azurerm_databricks_workspace" "this" {
  name                        = var.workspace_name
  resource_group_name         = var.resource_group_name
  location                    = var.region
  sku                         = "premium"
  managed_resource_group_name = "mrg-${var.workspace_name}"

  custom_parameters {
    no_public_ip       = true  # Secure Cluster Connectivity — no public IPs on workers
    virtual_network_id = var.vnet_id

    private_subnet_name = var.private_subnet_name
    public_subnet_name  = var.public_subnet_name

    # BUG FIXED: These must be azurerm_subnet_network_security_group_association
    # resource IDs — NOT the NSG resource ID itself.
    # See: https://registry.terraform.io/providers/hashicorp/azurerm/latest/docs/resources/databricks_workspace
    private_subnet_network_security_group_association_id = var.private_nsg_association_id
    public_subnet_network_security_group_association_id  = var.public_nsg_association_id

    storage_account_name     = substr("dbfs${replace(var.workspace_name, "-", "")}", 0, 24)
    storage_account_sku_name = "Standard_GRS"
  }

  tags = var.tags

  lifecycle {
    ignore_changes = [
      managed_resource_group_name
    ]
  }
}

#
# Private Endpoint for Databricks UI/API
#
# BUG FIXED: Private endpoints must be placed in a subnet WITHOUT Databricks delegation.
# The private and public subnets both have Microsoft.Databricks/workspaces delegation,
# which causes Azure to reject PE creation. A dedicated PE subnet (no delegation) is
# used instead, passed in via var.pe_subnet_id.
#

resource "azurerm_private_endpoint" "databricks_ui_api" {
  name                = "pe-${var.workspace_name}-ui-api"
  location            = var.region
  resource_group_name = var.resource_group_name
  subnet_id           = var.pe_subnet_id   # dedicated PE subnet — no Databricks delegation

  private_service_connection {
    name                           = "psc-${var.workspace_name}-ui-api"
    private_connection_resource_id = azurerm_databricks_workspace.this.id
    subresource_names              = ["databricks_ui_api"]
    is_manual_connection           = false
  }

  tags = var.tags
}
