#
# Identity Module
# Service principals, groups, and permission assignments
#

terraform {
  required_providers {
    databricks = {
      source = "databricks/databricks"
    }
  }
}

#
# Workspace Admin — the deploying user gets full workspace admin access
#

data "databricks_group" "admins" {
  display_name = "admins"  # Built-in workspace admin group — always exists
}

resource "databricks_user" "admin" {
  user_name    = var.admin_user
  display_name = var.admin_user
  # workspace_access and databricks_sql_access are granted via the admins group
}

resource "databricks_group_member" "admin_in_admins" {
  group_id  = data.databricks_group.admins.id
  member_id = databricks_user.admin.id
}

#
# Service Principals
# The CI/CD SP is registered at the account level by the prerequisites module.
# Use a data source lookup — idempotent whether the SP was auto-provisioned or
# already added to this workspace by a previous run.
#

data "databricks_service_principal" "cicd" {
  application_id = var.sp_client_id
}

#
# Groups
#

resource "databricks_group" "data_engineers" {
  display_name               = "data-engineers"
  allow_cluster_create       = true
  allow_instance_pool_create = true
  databricks_sql_access      = true
  workspace_access           = true
}

resource "databricks_group" "data_analysts" {
  display_name               = "data-analysts"
  allow_cluster_create       = false
  allow_instance_pool_create = false
  databricks_sql_access      = true
  workspace_access           = true
}

resource "databricks_group" "dr_operators" {
  display_name               = "dr-operators"
  allow_cluster_create       = true
  allow_instance_pool_create = true
  databricks_sql_access      = true
  workspace_access           = true
}

#
# Group Membership - CI/CD SP in DR Operators
#

resource "databricks_group_member" "cicd_in_dr_operators" {
  group_id  = databricks_group.dr_operators.id
  member_id = data.databricks_service_principal.cicd.id
}

#
# Cluster Policy Permissions
#

resource "databricks_permissions" "cluster_policy_engineers" {
  cluster_policy_id = var.cluster_policy_id

  access_control {
    group_name       = databricks_group.data_engineers.display_name
    permission_level = "CAN_USE"
  }

  access_control {
    group_name       = databricks_group.dr_operators.display_name
    permission_level = "CAN_USE"
  }
}

#
# SQL Warehouse Permissions
#

resource "databricks_permissions" "sql_warehouse_analysts" {
  count           = var.sql_warehouse_id != "" ? 1 : 0
  sql_endpoint_id = var.sql_warehouse_id

  access_control {
    group_name       = databricks_group.data_engineers.display_name
    permission_level = "CAN_MANAGE"
  }

  access_control {
    group_name       = databricks_group.data_analysts.display_name
    permission_level = "CAN_USE"
  }

  access_control {
    group_name       = databricks_group.dr_operators.display_name
    permission_level = "CAN_MANAGE"
  }
}

#
# Instance Pool Permissions
#

resource "databricks_permissions" "instance_pool" {
  instance_pool_id = var.instance_pool_id

  access_control {
    group_name       = databricks_group.data_engineers.display_name
    permission_level = "CAN_ATTACH_TO"
  }

  access_control {
    group_name       = databricks_group.dr_operators.display_name
    permission_level = "CAN_MANAGE"
  }
}
