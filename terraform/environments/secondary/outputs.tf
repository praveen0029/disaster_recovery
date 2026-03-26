output "workspace_url" {
  description = "Databricks workspace URL"
  value       = module.workspace.workspace_url
}

output "workspace_id" {
  description = "Databricks workspace resource ID"
  value       = module.workspace.workspace_id
}

output "workspace_numeric_id" {
  description = "Databricks workspace numeric ID"
  value       = module.workspace.workspace_numeric_id
}

output "adls_account_name" {
  description = "ADLS Gen2 storage account name"
  value       = module.workspace.adls_account_name
}

output "adls_primary_dfs_endpoint" {
  description = "ADLS Gen2 DFS endpoint"
  value       = module.workspace.adls_primary_dfs_endpoint
}

output "keyvault_uri" {
  description = "Key Vault URI"
  value       = module.secrets.keyvault_uri
}

output "metastore_id" {
  description = "Unity Catalog metastore ID (regional - separate from primary)"
  value       = module.unity_catalog.metastore_id
}

output "sql_warehouse_id" {
  description = "SQL Warehouse ID (PRO type - Serverless not available in South India)"
  value       = module.sql_warehouses.warehouse_id
}

output "instance_pool_id" {
  description = "Instance Pool ID"
  value       = module.compute.instance_pool_id
}

output "managed_identity_id" {
  description = "Managed Identity principal ID"
  value       = module.workspace.managed_identity_principal_id
}

output "access_connector_id" {
  description = "Databricks Access Connector resource ID"
  value       = module.workspace.access_connector_id
}
