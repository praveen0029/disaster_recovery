# Azure Databricks Disaster Recovery

Two-region active/passive Databricks DR setup on Azure (Central India → South India).
Fully automated via Terraform + `make`, with a Python-based workspace sync pipeline.

---

## Architecture

| Layer | Primary (Central India) | Secondary (South India DR) |
|---|---|---|
| **Workspace** | `adb-7405617632677144.4.azuredatabricks.net` | `adb-7405614226863773.13.azuredatabricks.net` |
| **Resource Group** | `rg-databricks-ci-primary` | `rg-databricks-si-secondary` |
| **ADLS Gen2** | `adlscilake01` | `adlssilake01` |
| **Key Vault** | `kv-ci-pri-01` | `kv-si-sec-01` |
| **Unity Catalog Metastore** | `17ee53a4-2f5b-4601-85a6-291f0e99106a` | `1a65214e-582b-4050-99be-07be61f0014e` |
| **SQL Warehouse** | `1e0591d3779a8b13` (PRO, active) | Skipped† |
| **Instance Pool** | `0323-024447-poked135-pool-bbh4k123` | `0323-054339-rebut151-pool-zcfzluxn` |
| **VNet** | `10.0.0.0/16` | `10.1.0.0/16` |
| **State** | Active (`is_active = true`) | Passive (`is_active = false`) |

> † SQL warehouse skipped in South India — regional VM capacity constraints cause provisioning timeouts.
> Create the warehouse manually post-failover, or run `make deploy-secondary` after failover.

### What gets created per workspace

- Resource Group
- VNet + 3 subnets (private, public, PE) + NSG with all Databricks-required rules
- Databricks Premium workspace (VNet-injected, Secure Cluster Connectivity — no public IPs)
- ADLS Gen2 storage account with containers: `bronze`, `silver`, `gold`, `metastore`
- User-assigned Managed Identity + Databricks Access Connector (Storage Blob Data Contributor)
- Azure Key Vault (stores SP credentials + workspace URL)
- Private Endpoint for Databricks UI/API
- Unity Catalog: metastore assignment, storage credential, external locations, catalogs (bronze/silver/gold), schemas
- Instance Pool + Cluster Policy
- SQL Warehouse (primary only)
- Databricks Jobs: `deep-clone-sync`, `uc-sync`, `dr-validation`
- Groups: `data-engineers`, `data-analysts`, `dr-operators`
- Admin user: `praveen.ssyy@hotmail.com` (workspace + metastore admin)

---

## Prerequisites

- Azure CLI (`az`)
- Terraform >= 1.5
- GNU Make
- Python 3.9+ with `pip`

```bash
az login
az account set --subscription 03a3583d-2be9-4817-8891-9c20cce17316
```

Install Python dependencies for the sync pipeline:

```bash
pip install -r uc_sync/requirements.txt
```

---

## One-Time Setup

### Step 1 — Bootstrap Terraform state storage

```bash
make bootstrap
```

Creates the Azure Storage Account used as Terraform backend for all environments.

### Step 2 — Create Service Principals

```bash
make prerequisites
```

Creates two Service Principals:

| SP | Application ID | Purpose |
|---|---|---|
| `sp-databricks-primary` | `10e9e2b8-9060-4e80-bfe0-cc47cd9a6b08` | Primary workspace automation |
| `sp-databricks-secondary` | `e63424df-5547-4012-a07e-ef2e99f8d956` | Secondary workspace automation |

Both SPs are assigned `Contributor` on the subscription and `account_admin` in the Databricks account.
SP secrets expire **2028-03-22**. Rotate before that date.

### Step 3 — Configure environment variables

```bash
cp .env.example .env
```

Then either fill in `.env` manually, or auto-populate SP credentials from Terraform state:

```bash
make prerequisites-env
```

Key values required in `.env`:

```bash
# Workspace endpoints
PRIMARY_WORKSPACE_URL=https://adb-7405617632677144.4.azuredatabricks.net
SECONDARY_WORKSPACE_URL=https://adb-7405614226863773.13.azuredatabricks.net

# Primary SP
PRIMARY_SP_CLIENT_ID=10e9e2b8-9060-4e80-bfe0-cc47cd9a6b08
PRIMARY_SP_CLIENT_SECRET=<primary-sp-secret>
PRIMARY_TENANT_ID=<your-tenant-id>

# Secondary SP
SECONDARY_SP_CLIENT_ID=e63424df-5547-4012-a07e-ef2e99f8d956
SECONDARY_SP_CLIENT_SECRET=<secondary-sp-secret>
SECONDARY_TENANT_ID=<your-tenant-id>

# Azure
AZURE_SUBSCRIPTION_ID=03a3583d-2be9-4817-8891-9c20cce17316
PRIMARY_RESOURCE_GROUP=rg-databricks-ci-primary
SECONDARY_RESOURCE_GROUP=rg-databricks-si-secondary

# ADLS accounts (for URL remapping in sync)
PRIMARY_ADLS_ACCOUNT=adlscilake01
SECONDARY_ADLS_ACCOUNT=adlssilake01

# Terraform state vars (also used by Makefile for TF_VAR_*)
ARM_SUBSCRIPTION_ID=03a3583d-2be9-4817-8891-9c20cce17316
ARM_TENANT_ID=<your-tenant-id>
DATABRICKS_ACCOUNT_ID=<your-databricks-account-id>
TF_VAR_sp_client_id=10e9e2b8-9060-4e80-bfe0-cc47cd9a6b08
TF_VAR_sp_client_secret=<primary-sp-secret>
TF_VAR_secondary_sp_client_id=e63424df-5547-4012-a07e-ef2e99f8d956
TF_VAR_secondary_sp_client_secret=<secondary-sp-secret>
```

### Step 4 — Deploy primary workspace (Central India)

```bash
make deploy-primary
```

### Step 5 — Deploy secondary workspace (South India)

```bash
make deploy-secondary
```

### Step 6 — Deploy shared resources (Azure Front Door)

```bash
make deploy-shared
```

`terraform/config/shared.tfvars` is pre-populated with the workspace URLs and Key Vault IDs from steps 4–5.

---

## Configuration Files

| File | Purpose |
|---|---|
| `terraform/config/global.tfvars` | Subscription ID, tenant, Databricks account ID |
| `terraform/config/primary.tfvars` | Central India workspace configuration |
| `terraform/config/secondary.tfvars` | South India DR workspace configuration |
| `terraform/config/shared.tfvars` | Azure Front Door + cross-workspace references |
| `.env` | Secrets and runtime config (not committed) |
| `.env.example` | Template — copy to `.env` and fill in values |

---

## Sync Pipeline (`uc_sync/`)

The `uc_sync/` directory contains the Python sync pipeline that continuously replicates workspace state from primary to secondary.

### What gets synced

| Phase | Step | What |
|---|---|---|
| 1 | `sync_identity` | Users, groups, service principals |
| 2 | `sync_compute` | Instance pools, cluster policies, SQL warehouses, cluster definitions |
| 3 | `sync_jobs` | Job definitions (schedules paused in secondary) |
| 4 | `sync_secret_scopes` | Secret scope metadata and ACLs |
| 4 | `sync_sql` | SQL queries, alerts, legacy dashboards |
| 4 | `sync_dashboards` | Lakeview dashboards from `/Shared/` |
| 5 | `sync_creds_and_locs` | Storage credentials + external locations |
| 5 | `sync_catalogs_schemas` | Unity Catalog catalogs and schemas |
| 5 | `sync_tables` | Delta tables via deep clone |
| 5 | `sync_views` | Unity Catalog views |
| 5 | `sync_uc_models` | Registered ML model metadata |
| 6 | `sync_repos` | Git repo registrations |
| 6 | `sync_workspace_files` | Notebooks/files in `/Shared/`, MLflow experiments |
| 7 | `sync_workspace_acls` | Workspace object ACLs |
| 7 | `sync_perms` | Unity Catalog grants (runs last) |

### Running the sync

All commands run from the `uc_sync/` directory:

```bash
cd uc_sync
```

**Full sync (all 15 steps):**

```bash
python run_full_sync.py
```

**Hourly sync (only steps configured as `hourly` in `.env`):**

```bash
python run_full_sync.py --interval-filter hourly
```

**Daily sync (all steps regardless of interval):**

```bash
python run_full_sync.py --interval-filter daily
```

**Run a single step in isolation:**

```bash
python sync_identity.py
python sync_compute.py
python sync_jobs.py
python sync_secret_scopes.py
python sync_sql.py
python sync_dashboards.py
python sync_creds_and_locs.py
python sync_catalogs_schemas.py
python sync_tables.py
python sync_views.py
python sync_uc_models.py
python sync_repos.py
python sync_workspace_files.py
python sync_workspace_acls.py
python sync_perms.py
```

### Sync output

- **Logs:** `uc_sync/logs/uc_sync.log` (structured JSON)
- **Reports:** `uc_sync/logs/sync_report_<timestamp>.json` (per-run summary)
- **State/checkpoints:** `uc_sync/state/` (checkpoint file for resume on failure)
- **Exit codes:** `0` = success, `1` = partial failure, `2` = critical failure

### Recommended cron schedule

```cron
# Hourly — tables, compute, jobs, permissions
*/60 * * * *  cd /path/to/azure_dbdr/uc_sync && python run_full_sync.py --interval-filter hourly

# Daily at 02:00 — identity, dashboards, workspace files, models
0 2 * * *  cd /path/to/azure_dbdr/uc_sync && python run_full_sync.py --interval-filter daily
```

Step intervals are configurable per step in `.env` (e.g. `SYNC_IDENTITY_INTERVAL=daily`).

---

## Daily Operations

### View Terraform outputs

```bash
make output-primary
make output-secondary
```

### Preview changes before applying

```bash
make plan-primary
make plan-secondary
```

### Redeploy after config change

```bash
make deploy-primary    # or deploy-secondary / deploy-shared
```

### Rotate SP secrets before expiry

```bash
make prerequisites-rotate
```

### Destroy (caution)

```bash
make destroy-primary CONFIRM=yes
make destroy-secondary CONFIRM=yes
make destroy-shared CONFIRM=yes
```

> **Key Vault soft-delete**: Azure Key Vault names are reserved for 90 days after deletion.
> If you destroy and redeploy, you must either purge the vault first (`az keyvault purge --name kv-ci-pri-01`)
> or use a different vault name.

---

## DR Runbook

### Failover (Primary → Secondary)

1. Confirm primary is unhealthy or region is down.
2. In `terraform/config/secondary.tfvars`, set `is_active = true`.
3. Run `make deploy-secondary` to provision the SQL warehouse and scale up resources.
4. Update DNS / Azure Front Door to route traffic to secondary workspace URL:
   `https://adb-7405614226863773.13.azuredatabricks.net`
5. Notify users of new workspace URL.

### Failback (Secondary → Primary)

1. Confirm primary region is healthy.
2. Verify data sync jobs (`deep-clone-sync`, `uc-sync`) have caught up.
3. Set `is_active = false` in secondary.tfvars, re-run `make deploy-secondary`.
4. Set `is_active = true` in primary.tfvars (should already be true), run `make deploy-primary`.
5. Revert DNS / Front Door to primary workspace URL:
   `https://adb-7405617632677144.4.azuredatabricks.net`

### Post-failover: provision SQL warehouse in South India

South India warehouse was skipped due to VM capacity constraints. After failover, when capacity is available:

```bash
# In terraform/config/secondary.tfvars:
# create_warehouse = true   (uncomment/set)
make deploy-secondary
```

---

## South India Regional Constraints

- No Serverless SQL Warehouses (only CLASSIC/PRO supported)
- No Serverless Workflows
- VM capacity issues for Standard_D series — provisioning can take 20+ minutes or fail entirely
- SQL warehouse creation skipped at deploy time; create post-failover when capacity allows
- Clusters with `spark.databricks.cluster.profile` in Spark conf are automatically stripped of that key when synced (incompatible with Unity Catalog access modes)

---

## Resource IDs Reference

### Primary (Central India)

```
Workspace URL:       https://adb-7405617632677144.4.azuredatabricks.net
Workspace ARM ID:    /subscriptions/03a3583d-2be9-4817-8891-9c20cce17316/resourceGroups/rg-databricks-ci-primary/providers/Microsoft.Databricks/workspaces/adb-centralindia-primary
Resource Group:      rg-databricks-ci-primary
ADLS Account:        adlscilake01
Key Vault:           kv-ci-pri-01
  Key Vault ID:      /subscriptions/03a3583d-2be9-4817-8891-9c20cce17316/resourceGroups/rg-databricks-ci-primary/providers/Microsoft.KeyVault/vaults/kv-ci-pri-01
Metastore ID:        17ee53a4-2f5b-4601-85a6-291f0e99106a
SQL Warehouse ID:    1e0591d3779a8b13
Instance Pool ID:    0323-024447-poked135-pool-bbh4k123
Access Connector:    /subscriptions/03a3583d-2be9-4817-8891-9c20cce17316/resourceGroups/rg-databricks-ci-primary/providers/Microsoft.Databricks/accessConnectors/adb-centralindia-connector
Managed Identity ID: e8716af7-9b4a-4eff-b072-e8ad28ee3918
```

### Secondary (South India)

```
Workspace URL:       https://adb-7405614226863773.13.azuredatabricks.net
Workspace ARM ID:    /subscriptions/03a3583d-2be9-4817-8891-9c20cce17316/resourceGroups/rg-databricks-si-secondary/providers/Microsoft.Databricks/workspaces/adb-southindia-secondary
Resource Group:      rg-databricks-si-secondary
ADLS Account:        adlssilake01
Key Vault:           kv-si-sec-01
  Key Vault ID:      /subscriptions/03a3583d-2be9-4817-8891-9c20cce17316/resourceGroups/rg-databricks-si-secondary/providers/Microsoft.KeyVault/vaults/kv-si-sec-01
Metastore ID:        1a65214e-582b-4050-99be-07be61f0014e
SQL Warehouse ID:    (none — skipped, see South India constraints)
Instance Pool ID:    0323-054339-rebut151-pool-zcfzluxn
Access Connector:    /subscriptions/03a3583d-2be9-4817-8891-9c20cce17316/resourceGroups/rg-databricks-si-secondary/providers/Microsoft.Databricks/accessConnectors/adb-southindia-connector
Managed Identity ID: 52c442c8-80b9-4887-972b-5eb314279246
```
