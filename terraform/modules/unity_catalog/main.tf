#
# Unity Catalog Module
# Regional metastore - each region requires its own metastore
# Unity Catalog metastores are regional and cannot be shared across regions
#

terraform {
  required_providers {
    databricks = {
      source                = "databricks/databricks"
      configuration_aliases = [databricks.workspace, databricks.mws]
    }
  }
}

#
# Metastore — create or reuse existing
# Azure limits one metastore per region per account. If one already exists
# (from a previous run), this data source finds it by name and reuses it
# instead of trying to create a duplicate.
#

locals {
  # If an existing metastore ID is provided (Azure limits 1 per region),
  # skip creation and reuse it. Otherwise create a new one.
  create_metastore = var.metastore_id == ""
  metastore_id     = local.create_metastore ? databricks_metastore.this[0].id : var.metastore_id
}

resource "databricks_metastore" "this" {
  provider      = databricks.mws
  count         = local.create_metastore ? 1 : 0
  name          = var.metastore_name
  region        = var.region
  storage_root  = "abfss://metastore@${var.adls_account_name}.dfs.core.windows.net/"
  owner         = var.admin_user
  force_destroy = true
}

#
# Metastore Data Access - using Access Connector (no secrets required)
#

resource "databricks_metastore_data_access" "this" {
  provider     = databricks.mws
  metastore_id = local.metastore_id
  name         = "da-${var.metastore_name}"
  is_default   = true

  azure_managed_identity {
    access_connector_id = var.access_connector_id
    managed_identity_id = var.managed_identity_id
  }
}

#
# Assign Metastore to Workspace
#

resource "databricks_metastore_assignment" "this" {
  provider     = databricks.mws
  workspace_id = var.workspace_id
  metastore_id = local.metastore_id
}

resource "databricks_default_namespace_setting" "bronze" {
  provider = databricks.workspace
  namespace {
    value = "bronze"
  }
  depends_on = [databricks_metastore_assignment.this]
}

#
# Metastore Admin Grants
#

# NOTE: Group-level metastore grants (data-engineers, data-analysts) are intentionally
# omitted here. Those groups are created by the identity module which runs AFTER
# unity_catalog. Adding them here would cause "principal not found" errors.
# Grant group-level permissions post-deployment via the Databricks UI or a
# separate Terraform run after the identity module has created the groups.

#
# Storage Credential — reuses the Access Connector identity for workspace-level access
# This is distinct from databricks_metastore_data_access (which is the metastore's
# own root storage). This credential is used by the External Locations below.
#

resource "databricks_storage_credential" "adls" {
  provider     = databricks.workspace
  name         = "sc-adls-${var.metastore_name}"
  metastore_id = local.metastore_id
  comment      = "Storage credential for ADLS Gen2 medallion containers"

  azure_managed_identity {
    access_connector_id = var.access_connector_id
    managed_identity_id = var.managed_identity_id
  }

  depends_on = [databricks_metastore_assignment.this]
}

#
# External Locations — register ADLS paths in Unity Catalog so catalogs can use
# them as storage roots. Required before any catalog references an abfss:// path.
#

resource "databricks_external_location" "bronze" {
  provider        = databricks.workspace
  name            = "bronze-adls"
  url             = "abfss://bronze@${var.adls_account_name}.dfs.core.windows.net/"
  credential_name = databricks_storage_credential.adls.id

  depends_on = [databricks_storage_credential.adls]
}

resource "databricks_external_location" "silver" {
  provider        = databricks.workspace
  name            = "silver-adls"
  url             = "abfss://silver@${var.adls_account_name}.dfs.core.windows.net/"
  credential_name = databricks_storage_credential.adls.id

  depends_on = [databricks_storage_credential.adls]
}

resource "databricks_external_location" "gold" {
  provider        = databricks.workspace
  name            = "gold-adls"
  url             = "abfss://gold@${var.adls_account_name}.dfs.core.windows.net/"
  credential_name = databricks_storage_credential.adls.id

  depends_on = [databricks_storage_credential.adls]
}

#
# Catalogs - Bronze, Silver, Gold (Medallion Architecture)
#

resource "databricks_catalog" "bronze" {
  provider     = databricks.workspace
  metastore_id = local.metastore_id
  name         = "bronze"
  comment      = "Raw ingestion layer - landing zone for unprocessed data"
  storage_root = "abfss://bronze@${var.adls_account_name}.dfs.core.windows.net/"

  properties = {
    tier        = "bronze"
    managed_by  = "terraform"
    purpose     = "raw-ingestion"
  }

  depends_on = [databricks_external_location.bronze]
}

resource "databricks_catalog" "silver" {
  provider     = databricks.workspace
  metastore_id = local.metastore_id
  name         = "silver"
  comment      = "Cleansed and conformed layer - validated and standardized data"
  storage_root = "abfss://silver@${var.adls_account_name}.dfs.core.windows.net/"

  properties = {
    tier        = "silver"
    managed_by  = "terraform"
    purpose     = "cleansed-conformed"
  }

  depends_on = [databricks_external_location.silver]
}

resource "databricks_catalog" "gold" {
  provider     = databricks.workspace
  metastore_id = local.metastore_id
  name         = "gold"
  comment      = "Business-level aggregated layer - analytics-ready data"
  storage_root = "abfss://gold@${var.adls_account_name}.dfs.core.windows.net/"

  properties = {
    tier        = "gold"
    managed_by  = "terraform"
    purpose     = "business-aggregated"
  }

  depends_on = [databricks_external_location.gold]
}

#
# Default Schemas in each catalog
#

resource "databricks_schema" "bronze_default" {
  provider     = databricks.workspace
  catalog_name = databricks_catalog.bronze.id
  name         = "default"
  comment      = "Default schema for bronze catalog"
}

resource "databricks_schema" "bronze_raw" {
  provider     = databricks.workspace
  catalog_name = databricks_catalog.bronze.id
  name         = "raw"
  comment      = "Raw ingested data without transformation"
}

resource "databricks_schema" "silver_default" {
  provider     = databricks.workspace
  catalog_name = databricks_catalog.silver.id
  name         = "default"
  comment      = "Default schema for silver catalog"
}

resource "databricks_schema" "silver_conformed" {
  provider     = databricks.workspace
  catalog_name = databricks_catalog.silver.id
  name         = "conformed"
  comment      = "Conformed data meeting business schema standards"
}

resource "databricks_schema" "gold_default" {
  provider     = databricks.workspace
  catalog_name = databricks_catalog.gold.id
  name         = "default"
  comment      = "Default schema for gold catalog"
}

resource "databricks_schema" "gold_marts" {
  provider     = databricks.workspace
  catalog_name = databricks_catalog.gold.id
  name         = "marts"
  comment      = "Business data marts for reporting and analytics"
}

# NOTE: Catalog-level grants (data-engineers, data-analysts) are intentionally
# omitted here. Those groups are created by the identity module which runs AFTER
# unity_catalog. Adding them here would cause "principal not found" errors.
# Grant group-level catalog permissions post-deployment via the Databricks UI or
# a separate Terraform run after the identity module has created the groups.
