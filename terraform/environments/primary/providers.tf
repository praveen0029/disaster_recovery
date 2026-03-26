terraform {
  required_version = ">= 1.5.0"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.90"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.36"
    }
  }
  # Storage connection details are supplied at init time via:
  #   terraform init -backend-config=../../config/backend.tfvars
  # Only the state file key is environment-specific and lives here.
  backend "azurerm" {
    key = "primary.terraform.tfstate"
  }
}

provider "azurerm" {
  features {
    key_vault {
      purge_soft_delete_on_destroy    = false
      recover_soft_deleted_key_vaults = true
    }
    resource_group {
      prevent_deletion_if_contains_resources = false
    }
  }
  subscription_id = var.subscription_id
  tenant_id       = var.tenant_id
  client_id       = var.sp_client_id
  client_secret   = var.sp_client_secret
}

# Workspace-level provider — used for cluster, SQL warehouse, job, identity resources
provider "databricks" {
  host                        = var.databricks_workspace_url != "" ? var.databricks_workspace_url : module.workspace.workspace_url
  azure_workspace_resource_id = var.databricks_workspace_resource_id != "" ? var.databricks_workspace_resource_id : module.workspace.workspace_id
  azure_client_id             = var.sp_client_id
  azure_client_secret         = var.sp_client_secret
  azure_tenant_id             = var.tenant_id
}

# Account-level provider — required for Unity Catalog metastore operations
# (databricks_metastore, databricks_metastore_data_access, databricks_metastore_assignment)
# The SP must be a Databricks account admin (set up by make prerequisites).
provider "databricks" {
  alias      = "mws"
  host       = "https://accounts.azuredatabricks.net"
  account_id = var.databricks_account_id
  azure_client_id     = var.sp_client_id
  azure_client_secret = var.sp_client_secret
  azure_tenant_id     = var.tenant_id
}
