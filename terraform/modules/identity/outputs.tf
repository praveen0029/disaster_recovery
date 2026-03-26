output "cicd_sp_id" {
  description = "CI/CD Service Principal Databricks ID"
  value       = data.databricks_service_principal.cicd.id
}

output "data_engineers_group_id" {
  description = "Data Engineers group ID"
  value       = databricks_group.data_engineers.id
}

output "data_analysts_group_id" {
  description = "Data Analysts group ID"
  value       = databricks_group.data_analysts.id
}

output "dr_operators_group_id" {
  description = "DR Operators group ID"
  value       = databricks_group.dr_operators.id
}
