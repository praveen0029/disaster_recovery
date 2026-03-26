output "metastore_id" {
  description = "Unity Catalog metastore ID"
  value       = local.metastore_id
}

output "metastore_name" {
  description = "Unity Catalog metastore name"
  value       = var.metastore_name
}

output "bronze_catalog_id" {
  description = "Bronze catalog ID"
  value       = databricks_catalog.bronze.id
}

output "silver_catalog_id" {
  description = "Silver catalog ID"
  value       = databricks_catalog.silver.id
}

output "gold_catalog_id" {
  description = "Gold catalog ID"
  value       = databricks_catalog.gold.id
}
