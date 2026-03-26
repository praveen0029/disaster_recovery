# Azure Databricks Disaster Recovery

Two-region active/passive Databricks DR setup on Azure (Central India → South India).
Fully automated via Terraform + `make`, with a Python-based workspace sync pipeline.

---

## Architecture

| Layer | Primary (Central India) | Secondary (South India DR) |
|---|---|---|
| **Workspace** | `<primary-workspace-url>` | `<secondary-workspace-url>` |
| **Resource Group** | `rg-databricks-ci-primary` | `rg-databricks-si-secondary` |
| **ADLS Gen2** | `adlscilake01` | `adlssilake01` |
| **Key Vault** | `kv-ci-pri-01` | `kv-si-sec-01` |
| **Unity Catalog Metastore** | `<primary-metastore-id>` | `<secondary-metastore-id>` |
| **SQL Warehouse** | `<primary-sql-warehouse-id>` (PRO, active) | Skipped† |
| **Instance Pool** | `<primary-instance-pool-id>` | `<secondary-instance-pool-id>` |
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
- Admin user: `<your-admin-email>` (workspace + metastore admin)

---

## Prerequisites

- Azure CLI (`az`)
- Terraform >= 1.5
- GNU Make
- Python 3.9+ with `pip`

```bash
az login
az account set --subscription <your-subscription-id>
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
| `sp-databricks-primary` | `<primary-sp-client-id>` | Primary workspace automation |
| `sp-databricks-secondary` | `<secondary-sp-client-id>` | Secondary workspace automation |

Both SPs are assigned `Contributor` on the subscription and `account_admin` in the Databricks account.
SP secrets expire after the configured duration. Rotate before that date using `make prerequisites-rotate`.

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
PRIMARY_WORKSPACE_URL=https://<primary-workspace-url>
SECONDARY_WORKSPACE_URL=https://<secondary-workspace-url>

# Primary SP
PRIMARY_SP_CLIENT_ID=<primary-sp-client-id>
PRIMARY_SP_CLIENT_SECRET=<primary-sp-client-secret>
PRIMARY_TENANT_ID=<your-tenant-id>

# Secondary SP
SECONDARY_SP_CLIENT_ID=<secondary-sp-client-id>
SECONDARY_SP_CLIENT_SECRET=<secondary-sp-client-secret>
SECONDARY_TENANT_ID=<your-tenant-id>

# Azure
AZURE_SUBSCRIPTION_ID=<your-subscription-id>
PRIMARY_RESOURCE_GROUP=rg-databricks-ci-primary
SECONDARY_RESOURCE_GROUP=rg-databricks-si-secondary

# ADLS accounts (for URL remapping in sync)
PRIMARY_ADLS_ACCOUNT=adlscilake01
SECONDARY_ADLS_ACCOUNT=adlssilake01

# Terraform state vars (also used by Makefile for TF_VAR_*)
ARM_SUBSCRIPTION_ID=<your-subscription-id>
ARM_TENANT_ID=<your-tenant-id>
DATABRICKS_ACCOUNT_ID=<your-databricks-account-id>
TF_VAR_sp_client_id=<primary-sp-client-id>
TF_VAR_sp_client_secret=<primary-sp-client-secret>
TF_VAR_secondary_sp_client_id=<secondary-sp-client-id>
TF_VAR_secondary_sp_client_secret=<secondary-sp-client-secret>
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
   `https://<secondary-workspace-url>`
5. Notify users of new workspace URL.

### Failback (Secondary → Primary)

1. Confirm primary region is healthy.
2. Verify data sync jobs (`deep-clone-sync`, `uc-sync`) have caught up.
3. Set `is_active = false` in secondary.tfvars, re-run `make deploy-secondary`.
4. Set `is_active = true` in primary.tfvars (should already be true), run `make deploy-primary`.
5. Revert DNS / Front Door to primary workspace URL:
   `https://<primary-workspace-url>`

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

After deployment, retrieve actual resource IDs from Terraform outputs:

```bash
make output-primary
make output-secondary
```

### Primary (Central India)

```
Workspace URL:       https://<primary-workspace-url>
Workspace ARM ID:    /subscriptions/<your-subscription-id>/resourceGroups/rg-databricks-ci-primary/providers/Microsoft.Databricks/workspaces/adb-centralindia-primary
Resource Group:      rg-databricks-ci-primary
ADLS Account:        adlscilake01
Key Vault:           kv-ci-pri-01
  Key Vault ID:      /subscriptions/<your-subscription-id>/resourceGroups/rg-databricks-ci-primary/providers/Microsoft.KeyVault/vaults/kv-ci-pri-01
Metastore ID:        <primary-metastore-id>
SQL Warehouse ID:    <primary-sql-warehouse-id>
Instance Pool ID:    <primary-instance-pool-id>
Access Connector:    /subscriptions/<your-subscription-id>/resourceGroups/rg-databricks-ci-primary/providers/Microsoft.Databricks/accessConnectors/adb-centralindia-connector
Managed Identity ID: <primary-managed-identity-id>
```

### Secondary (South India)

```
Workspace URL:       https://<secondary-workspace-url>
Workspace ARM ID:    /subscriptions/<your-subscription-id>/resourceGroups/rg-databricks-si-secondary/providers/Microsoft.Databricks/workspaces/adb-southindia-secondary
Resource Group:      rg-databricks-si-secondary
ADLS Account:        adlssilake01
Key Vault:           kv-si-sec-01
  Key Vault ID:      /subscriptions/<your-subscription-id>/resourceGroups/rg-databricks-si-secondary/providers/Microsoft.KeyVault/vaults/kv-si-sec-01
Metastore ID:        <secondary-metastore-id>
SQL Warehouse ID:    (none — skipped, see South India constraints)
Instance Pool ID:    <secondary-instance-pool-id>
Access Connector:    /subscriptions/<your-subscription-id>/resourceGroups/rg-databricks-si-secondary/providers/Microsoft.Databricks/accessConnectors/adb-southindia-connector
Managed Identity ID: <secondary-managed-identity-id>
```
