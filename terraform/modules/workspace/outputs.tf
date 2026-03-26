output "workspace_url" {
  description = "Databricks workspace URL"
  value       = "https://${azurerm_databricks_workspace.this.workspace_url}"
}

output "workspace_id" {
  description = "Databricks workspace Azure resource ID"
  value       = azurerm_databricks_workspace.this.id
}

output "workspace_numeric_id" {
  description = "Databricks workspace numeric ID"
  value       = azurerm_databricks_workspace.this.workspace_id
}

output "adls_account_name" {
  description = "ADLS Gen2 storage account name"
  value       = azurerm_storage_account.adls.name
}

output "adls_primary_dfs_endpoint" {
  description = "ADLS Gen2 primary DFS endpoint"
  value       = azurerm_storage_account.adls.primary_dfs_endpoint
}

output "managed_identity_principal_id" {
  description = "User Assigned Managed Identity principal ID"
  value       = azurerm_user_assigned_identity.databricks.principal_id
}

output "managed_identity_id" {
  description = "User Assigned Managed Identity ARM resource ID (required for metastore data access)"
  value       = azurerm_user_assigned_identity.databricks.id
}

output "managed_identity_client_id" {
  description = "User Assigned Managed Identity client ID"
  value       = azurerm_user_assigned_identity.databricks.client_id
}

output "access_connector_id" {
  description = "Databricks Access Connector resource ID"
  value       = azurerm_databricks_access_connector.this.id
}

output "adls_id" {
  description = "ADLS Gen2 storage account resource ID"
  value       = azurerm_storage_account.adls.id
}
