# =============================================================================
# Outputs — copy these into your .env file
#
# To display:  make prerequisites-show
# To write .env automatically:  make prerequisites-env
#
# SECURITY: These values are sensitive. Do not log them in CI/CD pipelines.
# =============================================================================

# ── Primary SP ────────────────────────────────────────────────────────────────

output "primary_sp_client_id" {
  description = "Application (client) ID for the primary CI/CD Service Principal."
  value       = azuread_application.primary.client_id
  sensitive   = false  # client_id is not a secret — safe to display
}

output "primary_sp_object_id" {
  description = "Object ID of the primary Service Principal (needed for KV access policies)."
  value       = azuread_service_principal.primary.object_id
  sensitive   = false
}

output "primary_sp_client_secret" {
  description = "Client secret for the primary SP. Copy to PRIMARY_SP_CLIENT_SECRET in .env."
  value       = azuread_service_principal_password.primary.value
  sensitive   = true  # Never printed by default — use: terraform output -raw primary_sp_client_secret
}

output "primary_sp_secret_expiry" {
  description = "UTC datetime when the primary SP secret expires. Set a calendar reminder before this date."
  value       = azuread_service_principal_password.primary.end_date
  sensitive   = false
}

# ── Secondary SP ──────────────────────────────────────────────────────────────

output "secondary_sp_client_id" {
  description = "Application (client) ID for the secondary CI/CD Service Principal."
  value       = azuread_application.secondary.client_id
  sensitive   = false
}

output "secondary_sp_object_id" {
  description = "Object ID of the secondary Service Principal."
  value       = azuread_service_principal.secondary.object_id
  sensitive   = false
}

output "secondary_sp_client_secret" {
  description = "Client secret for the secondary SP. Copy to SECONDARY_SP_CLIENT_SECRET in .env."
  value       = azuread_service_principal_password.secondary.value
  sensitive   = true
}

output "secondary_sp_secret_expiry" {
  description = "UTC datetime when the secondary SP secret expires."
  value       = azuread_service_principal_password.secondary.end_date
  sensitive   = false
}

# ── Summary ───────────────────────────────────────────────────────────────────

output "next_steps" {
  description = "What to do after prerequisites apply."
  sensitive   = false
  value       = <<-EOT

    ✅ Prerequisites created successfully.

    Next steps:
      1. Run: make prerequisites-env
         → Writes PRIMARY_SP_CLIENT_ID, PRIMARY_SP_CLIENT_SECRET,
           SECONDARY_SP_CLIENT_ID, SECONDARY_SP_CLIENT_SECRET to your .env

      2. Verify .env has all four values filled in.

      3. Run: make bootstrap
         → Creates the Azure Storage Account for remote Terraform state.

      4. Run: make deploy-primary
         → Deploys Databricks workspace in Central India.

      5. Run: make deploy-secondary
         → Deploys Databricks DR workspace in South India.

      6. Fill in shared.tfvars with workspace URLs and KV IDs from outputs.

      7. Run: make deploy-shared
         → Deploys Azure Front Door for DR routing.

    Secret expiry reminder:
      Primary  : ${azuread_service_principal_password.primary.end_date}
      Secondary: ${azuread_service_principal_password.secondary.end_date}

    To rotate secrets before expiry:
      terraform -chdir=terraform/prerequisites apply -target=time_rotating.sp_secret
      make prerequisites-env  (rewrites .env with new secrets)

  EOT
}
