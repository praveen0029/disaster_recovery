terraform {
  required_version = ">= 1.5.0"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.90"
    }
    azuread = {
      source  = "hashicorp/azuread"
      version = "~> 2.47"
    }
    time = {
      source  = "hashicorp/time"
      version = "~> 0.11"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.36"
    }
    null = {
      source  = "hashicorp/null"
      version = "~> 3.0"
    }
  }

  # ── Local state is intentional ───────────────────────────────────────────────
  # This module runs BEFORE the remote backend exists (it creates the SPs that
  # will deploy everything else). Remote state is not available at this stage.
  #
  # WARNING: This state file contains SP client secrets.
  #   - It is listed in .gitignore — NEVER commit it.
  #   - Store it securely (Azure Blob, 1Password, etc.) after first run.
  #   - Path: terraform/prerequisites/terraform.tfstate
}

# ── Azure Resource Manager ────────────────────────────────────────────────────
# Uses your personal "az login" credentials.
# You must be Owner or have Contributor + User Access Administrator on the subscription.
provider "azurerm" {
  features {}
  subscription_id = var.subscription_id

  # Disable auto-registration — we manage it explicitly below.
  skip_provider_registration = false
}

# ── Azure Active Directory ────────────────────────────────────────────────────
# Uses your personal "az login" credentials.
# You must be able to create App Registrations in the tenant.
provider "azuread" {
  tenant_id = var.tenant_id
}

# ── Time provider ─────────────────────────────────────────────────────────────
# Used for SP secret expiry date calculation.
provider "time" {}

# ── Databricks Account-level provider ─────────────────────────────────────────
# Uses your personal "az login" credentials (must be Databricks account admin).
# Registers the SPs and admin user as Databricks account admins so Terraform
# can manage metastore operations without manual intervention.
provider "databricks" {
  host            = "https://accounts.azuredatabricks.net"
  account_id      = var.databricks_account_id
  azure_tenant_id = var.tenant_id
}
