output "keyvault_id" {
  description = "Key Vault resource ID"
  value       = azurerm_key_vault.this.id
}

output "keyvault_uri" {
  description = "Key Vault URI"
  value       = azurerm_key_vault.this.vault_uri
}

output "keyvault_name" {
  description = "Key Vault name"
  value       = azurerm_key_vault.this.name
}

output "secret_scope_name" {
  description = "Databricks secret scope name backed by Azure Key Vault"
  value       = databricks_secret_scope.akv.name
}
