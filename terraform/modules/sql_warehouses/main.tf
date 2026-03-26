#
# SQL Warehouses Module
# IMPORTANT: South India does NOT support SERVERLESS SQL Warehouses
# Primary (Central India): use SERVERLESS or PRO
# Secondary (South India, passive): warehouse skipped to avoid VM capacity
#   timeouts — DR warehouses can be created post-failover if needed.
#
# Set var.create_warehouse = false (the default for passive workspaces) to skip.
#

terraform {
  required_providers {
    databricks = {
      source = "databricks/databricks"
    }
  }
}

locals {
  # DR workspace: use minimum auto-stop (10 min). Active: 30 min.
  # Minimum auto_stop_mins is 10 (Databricks enforced).
  auto_stop_mins = var.is_active ? 30 : 10
}

resource "databricks_sql_endpoint" "analytics" {
  count = var.create_warehouse ? 1 : 0

  name             = "analytics-${var.region}"
  cluster_size     = var.is_active ? "Medium" : "2X-Small"
  warehouse_type   = var.warehouse_type
  max_num_clusters = var.is_active ? 2 : 1
  auto_stop_mins   = local.auto_stop_mins

  # RELIABILITY_OPTIMIZED uses on-demand VMs — avoids spot capacity failures
  spot_instance_policy = "RELIABILITY_OPTIMIZED"

  # Use current stable channel
  channel {
    name = "CHANNEL_NAME_CURRENT"
  }

  enable_photon             = true
  enable_serverless_compute = var.warehouse_type == "SERVERLESS" ? true : false

  tags {
    # Prefixed with "db_" to avoid conflicts with Databricks reserved tag key names
    custom_tags {
      key   = "db_environment"
      value = lookup(var.tags, "environment", "production")
    }
    custom_tags {
      key   = "db_region"
      value = var.region
    }
    custom_tags {
      key   = "db_dr_role"
      value = lookup(var.tags, "dr_role", "unknown")
    }
    custom_tags {
      key   = "db_managed_by"
      value = "terraform"
    }
    custom_tags {
      key   = "warehouse_type"
      value = var.warehouse_type
    }
  }
}
