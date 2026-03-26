# =============================================================================
# PRIMARY ENVIRONMENT — Central India (Active / Production)
#
# - is_active = true  → jobs run, instance pool keeps 2 idle nodes
# - warehouse_type    → PRO (SERVERLESS also supported in Central India)
# - Compliance        → all production workloads run here; RPO = 1 hour
# =============================================================================

# ── Region & Role ─────────────────────────────────────────────────────────────
region    = "centralindia"
is_active = true

# ── Databricks Compute ────────────────────────────────────────────────────────
warehouse_type = "PRO"

# ── Networking ────────────────────────────────────────────────────────────────
vnet_address_space  = "10.0.0.0/16"
private_subnet_cidr = "10.0.1.0/24"   # Databricks-delegated (worker nodes)
public_subnet_cidr  = "10.0.2.0/24"   # Databricks-delegated (control plane)
pe_subnet_cidr      = "10.0.3.0/24"   # Private endpoints only — no Databricks delegation

# ── Resource Names ────────────────────────────────────────────────────────────
# Fresh names used to avoid conflicts with soft-deleted resources from previous runs.
resource_group_name = "rg-databricks-ci-primary"
workspace_name      = "adb-centralindia-primary"
adls_account_name   = "adlscilake01"
keyvault_name       = "kv-ci-pri-01"
metastore_name      = "uc-metastore-primary"
# Existing Central India metastore — reuse instead of creating a new one.
metastore_id        = "17ee53a4-2f5b-4601-85a6-291f0e99106a"

# ── Tags ──────────────────────────────────────────────────────────────────────
tags = {
  environment         = "production"
  region              = "centralindia"
  dr_role             = "primary"
  managed_by          = "terraform"
  business_unit       = "data-platform"
  cost_center         = "engineering"
  data_classification = "confidential"
  compliance          = ""
}
