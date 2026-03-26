output "deep_clone_job_id" {
  description = "Deep Clone Sync job ID"
  value       = databricks_job.deep_clone_sync.id
}

output "uc_sync_job_id" {
  description = "UC Sync job ID"
  value       = databricks_job.uc_sync.id
}

output "dr_validation_job_id" {
  description = "DR Validation job ID"
  value       = databricks_job.dr_validation.id
}
