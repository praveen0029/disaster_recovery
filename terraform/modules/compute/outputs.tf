output "instance_pool_id" {
  description = "Instance Pool ID"
  value       = databricks_instance_pool.this.id
}

output "cluster_policy_id" {
  description = "Cluster Policy ID"
  value       = databricks_cluster_policy.this.id
}

output "shared_cluster_id" {
  description = "Shared autoscaling cluster ID (not pre-created — users create via cluster policy)"
  value       = null
}
