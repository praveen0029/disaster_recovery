# =============================================================================
# SHARED ENVIRONMENT — Global Resources (Azure Front Door, cross-workspace KV)
#
# IMPORTANT: The four values marked "populate after deploy" below are outputs
# from the primary and secondary environments. They will be empty on first run.
# Workflow:
#   1. make deploy-primary
#   2. make deploy-secondary
#   3. make output-primary   → copy workspace_url, keyvault_id here
#   4. make output-secondary → copy workspace_url, keyvault_id here
#   5. make deploy-shared
# =============================================================================

# ── Shared Resources ──────────────────────────────────────────────────────────
resource_group_name = "databricks-shared-rg"
region              = "centralindia"
front_door_name     = "afd-databricks-dr"

# ── Workspace URLs (populate after primary + secondary deploy) ────────────────
primary_workspace_url   = "https://adb-7405617632677144.4.azuredatabricks.net"
secondary_workspace_url = "https://adb-7405614226863773.13.azuredatabricks.net"

# ── Key Vault References (populate after primary + secondary deploy) ──────────
primary_keyvault_name   = "kv-ci-pri-01"
secondary_keyvault_name = "kv-si-sec-01"
primary_keyvault_id     = "/subscriptions/03a3583d-2be9-4817-8891-9c20cce17316/resourceGroups/rg-databricks-ci-primary/providers/Microsoft.KeyVault/vaults/kv-ci-pri-01"
secondary_keyvault_id   = "/subscriptions/03a3583d-2be9-4817-8891-9c20cce17316/resourceGroups/rg-databricks-si-secondary/providers/Microsoft.KeyVault/vaults/kv-si-sec-01"

# ── Tags ──────────────────────────────────────────────────────────────────────
tags = {
  environment         = "production"
  region              = "centralindia"
  component           = "shared"
  managed_by          = "terraform"
  business_unit       = "data-platform"
  cost_center         = "engineering"
  data_classification = "confidential"
  compliance          = ""
}
