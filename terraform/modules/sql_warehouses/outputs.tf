output "warehouse_id" {
  description = "SQL Warehouse ID (empty string if create_warehouse = false)"
  value       = var.create_warehouse ? databricks_sql_endpoint.analytics[0].id : ""
}

output "warehouse_name" {
  description = "SQL Warehouse name"
  value       = var.create_warehouse ? databricks_sql_endpoint.analytics[0].name : ""
}

output "warehouse_jdbc_url" {
  description = "JDBC connection URL for SQL Warehouse"
  value       = var.create_warehouse ? databricks_sql_endpoint.analytics[0].jdbc_url : ""
}

output "warehouse_odbc_params" {
  description = "ODBC connection parameters"
  value       = var.create_warehouse ? databricks_sql_endpoint.analytics[0].odbc_params : []
}
