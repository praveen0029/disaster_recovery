#
# Compute Module
# Instance Pool, Cluster Policy, and Shared Autoscaling Cluster
# NOTE: South India does NOT support Serverless Compute - Classic only
#

terraform {
  required_providers {
    databricks = {
      source = "databricks/databricks"
    }
  }
}

locals {
  # In DR (passive) state: pool keeps 0 idle instances to minimize cost
  # In active state: pool keeps 2 idle instances for fast startup
  pool_min_idle = var.is_active ? 2 : 0

  # Databricks reserves tag keys that match its default cluster/pool tags
  # (e.g. environment, region, managed_by, dr_role, business_unit, cost_center,
  # data_classification, compliance). Passing these as custom_tags causes an error.
  # Use a safe prefix so they are still identifiable without conflicting.
  safe_tags = {
    for k, v in var.tags : "db_${k}" => v
  }

  # Spark configuration for production clusters
  # Note: spark.databricks.cluster.profile and spark.databricks.repl.allowedLanguages
  # are NOT allowed when data_security_mode is set (USER_ISOLATION mode)
  spark_conf = {
    "spark.databricks.delta.preview.enabled"             = "true"
    "spark.databricks.delta.optimizeWrite.enabled"       = "true"
    "spark.databricks.delta.autoCompact.enabled"         = "true"
    "spark.databricks.delta.retentionDurationCheck.enabled" = "false"
    "spark.sql.streaming.checkpointLocation"             = "dbfs:/checkpoints"
    "spark.databricks.io.cache.enabled"                  = "true"
    "spark.databricks.io.cache.maxDiskUsage"             = "50g"
    "spark.databricks.io.cache.maxMetaDataCache"         = "1g"
    "spark.sql.adaptive.enabled"                         = "true"
    "spark.sql.adaptive.coalescePartitions.enabled"      = "true"
    "spark.sql.shuffle.partitions"                       = "auto"
    "spark.databricks.delta.schema.autoMerge.enabled"    = "true"
  }
}

#
# Cluster Policy - enforces guardrails on cluster configurations
#

resource "databricks_cluster_policy" "this" {
  name = "policy-${var.region}-standard"

  definition = jsonencode({
    "dbus_per_hour" = {
      "type"            = "range"
      "maxValue"        = 100
      "defaultValue"    = 20
      "isOptional"      = false
    }
    "autotermination_minutes" = {
      "type"            = "range"
      "minValue"        = 10
      "maxValue"        = 120
      "defaultValue"    = 60
      "isOptional"      = false
    }
    "node_type_id" = {
      "type"            = "allowlist"
      "values"          = [
        "Standard_DS3_v2",
        "Standard_DS4_v2",
        "Standard_DS5_v2",
        "Standard_D4s_v3",
        "Standard_D8s_v3"
      ]
      "defaultValue"    = var.node_type_id
      "isOptional"      = false
    }
    "driver_node_type_id" = {
      "type"            = "allowlist"
      "values"          = [
        "Standard_DS3_v2",
        "Standard_DS4_v2",
        "Standard_DS5_v2",
        "Standard_D4s_v3",
        "Standard_D8s_v3"
      ]
      "isOptional"      = true
    }
    "spark_version" = {
      "type"            = "unlimited"
      "defaultValue"    = "auto:latest-lts"
      "isOptional"      = false
    }
    # custom_tags.* removed — pool-backed clusters cannot re-declare pool's tag keys
    "instance_pool_id" = {
      "type"            = "fixed"
      "value"           = databricks_instance_pool.this.id
      "hidden"          = true
    }
  })
}

#
# Instance Pool - pre-warmed instances for faster cluster startup
#

resource "databricks_instance_pool" "this" {
  instance_pool_name                    = "pool-${var.region}-standard"
  min_idle_instances                    = local.pool_min_idle
  max_capacity                          = 20
  idle_instance_autotermination_minutes = 60
  node_type_id                          = var.node_type_id
  enable_elastic_disk                   = true

  azure_attributes {
    availability       = "ON_DEMAND_AZURE"
    spot_bid_max_price = 100
  }

  disk_spec {
    disk_type {
      azure_disk_volume_type = "PREMIUM_LRS"
    }
    disk_size  = 128
    disk_count = 1
  }

  custom_tags = merge(local.safe_tags, {
    "component" = "instance-pool"
  })

  lifecycle {
    ignore_changes = [
      # Ignore running instance count changes (managed at runtime)
      min_idle_instances
    ]
  }
}

# NOTE: A pre-started shared cluster is intentionally NOT created here.
# Creating a running cluster via Terraform causes a 30-minute wait for Azure
# to provision VMs, which can fail due to regional capacity constraints.
# Users can create clusters through the Databricks UI using the cluster policy
# and instance pool defined above. Jobs use per-task new_cluster specs.
