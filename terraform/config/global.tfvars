# =============================================================================
# GLOBAL VARIABLES
# Shared across ALL environments: bootstrap, primary, secondary, shared.
#
# These values are non-sensitive (identifiers, not credentials) and safe
# to commit to version control.
#
# SECRETS — never put here. Set as environment variables before running make:
#   On local dev  : copy .env.example → .env, fill values, then run make
#   On CI/CD      : inject via pipeline secrets as TF_VAR_* env vars
# =============================================================================

# ── Azure Identity ────────────────────────────────────────────────────────────
subscription_id        = "03a3583d-2be9-4817-8891-9c20cce17316"
tenant_id              = "f0ed4566-5f94-44c3-afb9-49fce94417bd"
databricks_account_id  = "25d8163e-dd1e-454d-a440-c5b1ff0bc773"

# ── Compute ───────────────────────────────────────────────────────────────────
# VM size used for all Databricks clusters and instance pools.
node_type_id = "Standard_DS3_v2"

# ── Admin User ────────────────────────────────────────────────────────────────
# Your Azure AD / Databricks account email. Granted:
#   - Metastore owner (Unity Catalog admin)
#   - Workspace admin (both primary and secondary)
admin_user = "praveen.ssyy@hotmail.com" 

# ── Monitoring ────────────────────────────────────────────────────────────────
# Populate after Log Analytics Workspace is provisioned. Leave empty to skip.
log_analytics_workspace_id = ""
