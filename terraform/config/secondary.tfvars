# =============================================================================
# SECONDARY ENVIRONMENT — South India (Passive / DR Standby)
#
# REGIONAL CONSTRAINTS — South India does NOT support:
#   ✗ Serverless SQL Warehouses  → warehouse_type must be PRO or CLASSIC
#   ✗ Serverless Workflows       → jobs use classic clusters
#   ✗ Serverless Compute         → instance pools use standard VMs
#
# - is_active = false → jobs paused, pool has 0 idle nodes (cost-optimised)
# - DR validation job runs daily to verify standby readiness
# - Compliance: DR region must remain within India geography; RTO = 30 min
# =============================================================================

# ── Region & Role ─────────────────────────────────────────────────────────────
region    = "southindia"
is_active = false

# ── Databricks Compute ────────────────────────────────────────────────────────
# DO NOT change to SERVERLESS — not available in South India.
warehouse_type = "CLASSIC"

# ── Networking ────────────────────────────────────────────────────────────────
vnet_address_space  = "10.1.0.0/16"
private_subnet_cidr = "10.1.1.0/24"   # Databricks-delegated (worker nodes)
public_subnet_cidr  = "10.1.2.0/24"   # Databricks-delegated (control plane)
pe_subnet_cidr      = "10.1.3.0/24"   # Private endpoints only — no Databricks delegation

# ── Resource Names ────────────────────────────────────────────────────────────
resource_group_name = "rg-databricks-si-secondary"
workspace_name      = "adb-southindia-secondary"
adls_account_name   = "adlssilake01"
keyvault_name       = "kv-si-sec-01"
metastore_name      = "uc-metastore-secondary"
# Existing South India metastore — reuse instead of creating a new one.
metastore_id        = "1a65214e-582b-4050-99be-07be61f0014e"

# ── Tags ──────────────────────────────────────────────────────────────────────
tags = {
  environment         = "production"
  region              = "southindia"
  dr_role             = "secondary"
  managed_by          = "terraform"
  business_unit       = "data-platform"
  cost_center         = "engineering"
  data_classification = "confidential"
  compliance          = ""
}
