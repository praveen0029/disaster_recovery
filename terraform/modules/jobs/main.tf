#
# Jobs Module
# Databricks Jobs for Deep Clone Sync, UC Sync, and DR Validation
# NOTE: South India does NOT support Serverless Workflows
# All jobs use Classic compute task clusters
#

terraform {
  required_providers {
    databricks = {
      source = "databricks/databricks"
    }
  }
}

locals {
  # Deep clone runs in primary (active) workspace, syncing data to DR
  # max_concurrent_runs=1 in primary (active), 0 means disabled in DR standby
  deep_clone_max_concurrent = var.is_active ? 1 : 0

  # UC sync also runs in primary only
  uc_sync_max_concurrent = var.is_active ? 1 : 0

  # DR validation runs in secondary (DR) workspace
  dr_validation_max_concurrent = var.is_active ? 0 : 1

  # Databricks reserves certain tag key names (environment, region, managed_by, etc.)
  # for cluster and pool custom_tags. Prefix with "db_" to avoid conflicts.
  safe_tags = {
    for k, v in var.tags : "db_${k}" => v
  }
}

#
# Job: Deep Clone Sync
# Runs in PRIMARY workspace, syncs Delta tables to DR via DEEP CLONE
#

resource "databricks_job" "deep_clone_sync" {
  name                = "deep-clone-sync-${var.region}"
  max_concurrent_runs = local.deep_clone_max_concurrent

  schedule {
    quartz_cron_expression = "0 0 * * * ?"  # Every hour
    timezone_id            = "Asia/Kolkata"
    pause_status           = var.is_active ? "UNPAUSED" : "PAUSED"
  }

  task {
    task_key = "deep_clone_incremental"

    notebook_task {
      notebook_path = "/Repos/production/notebooks/deep_clone_incremental"
      base_parameters = {
        target_catalog  = "bronze"
        source_catalog  = "bronze"
        parallelism     = "10"
        rpo_hours       = "1"
      }
    }

    new_cluster {
      spark_version    = "15.4.x-scala2.12"
      # node_type_id inherited from instance pool — cannot set both
      instance_pool_id = var.instance_pool_id

      autoscale {
        min_workers = 2
        max_workers = 8
      }

      spark_conf = {
        "spark.databricks.delta.preview.enabled"       = "true"
        "spark.databricks.delta.optimizeWrite.enabled" = "true"
      }

      azure_attributes {
        availability       = "SPOT_WITH_FALLBACK_AZURE"
        spot_bid_max_price = 100
        first_on_demand    = 1
      }

      # custom_tags omitted — cluster uses instance pool and cannot
      # re-declare tag keys already set on the pool
    }

    timeout_seconds                    = 7200  # 2 hours max
    retry_on_timeout                   = false
    max_retries                        = 1
    min_retry_interval_millis          = 300000  # 5 minutes
  }

  email_notifications {
    on_failure = ["data-platform-alerts@bank.internal"]
  }

  # tags omitted — job-level tag keys also conflict with instance pool custom tag keys
}

#
# Job: Unity Catalog Sync
# Multi-task job syncing UC objects from primary to secondary
# Runs in PRIMARY workspace only
#

resource "databricks_job" "uc_sync" {
  name                = "uc-sync-${var.region}"
  max_concurrent_runs = local.uc_sync_max_concurrent

  schedule {
    quartz_cron_expression = "0 0 */4 * * ?"  # Every 4 hours
    timezone_id            = "Asia/Kolkata"
    pause_status           = var.is_active ? "UNPAUSED" : "PAUSED"
  }

  # Task 1: Sync Storage Credentials
  task {
    task_key = "sync_creds"

    notebook_task {
      notebook_path = "/Repos/production/uc_sync/sync_creds_and_locs"
      base_parameters = {
        step = "credentials"
      }
    }

    new_cluster {
      spark_version = "15.4.x-scala2.12"
      node_type_id  = var.node_type_id
      num_workers   = 1

      spark_conf = {
        "spark.databricks.delta.preview.enabled" = "true"
      }

      azure_attributes {
        availability = "ON_DEMAND_AZURE"
      }

      custom_tags = merge(local.safe_tags, {
        "job"  = "uc-sync"
        "task" = "sync-creds"
      })
    }
  }

  # Task 2: Sync External Locations (depends on credentials)
  task {
    task_key = "sync_locations"
    depends_on {
      task_key = "sync_creds"
    }

    notebook_task {
      notebook_path = "/Repos/production/uc_sync/sync_creds_and_locs"
      base_parameters = {
        step = "locations"
      }
    }

    new_cluster {
      spark_version = "15.4.x-scala2.12"
      node_type_id  = var.node_type_id
      num_workers   = 1

      azure_attributes {
        availability = "ON_DEMAND_AZURE"
      }

      custom_tags = merge(local.safe_tags, {
        "job"  = "uc-sync"
        "task" = "sync-locations"
      })
    }
  }

  # Task 3: Sync Catalogs and Schemas (depends on locations)
  task {
    task_key = "sync_catalogs"
    depends_on {
      task_key = "sync_locations"
    }

    notebook_task {
      notebook_path = "/Repos/production/uc_sync/sync_catalogs_schemas"
    }

    new_cluster {
      spark_version = "15.4.x-scala2.12"
      node_type_id  = var.node_type_id
      num_workers   = 1

      azure_attributes {
        availability = "ON_DEMAND_AZURE"
      }

      custom_tags = merge(local.safe_tags, {
        "job"  = "uc-sync"
        "task" = "sync-catalogs"
      })
    }
  }

  # Task 4: Sync Tables (depends on catalogs, uses instance pool for parallelism)
  task {
    task_key = "sync_tables"
    depends_on {
      task_key = "sync_catalogs"
    }

    notebook_task {
      notebook_path = "/Repos/production/uc_sync/sync_tables"
      base_parameters = {
        parallelism = "10"
      }
    }

    new_cluster {
      spark_version    = "15.4.x-scala2.12"
      # node_type_id inherited from instance pool — cannot set both
      instance_pool_id = var.instance_pool_id

      autoscale {
        min_workers = 2
        max_workers = 8
      }

      azure_attributes {
        availability       = "SPOT_WITH_FALLBACK_AZURE"
        spot_bid_max_price = 100
      }

      # custom_tags omitted — cluster uses instance pool and cannot
      # re-declare tag keys already set on the pool
    }

    timeout_seconds = 14400  # 4 hours
  }

  # Task 5: Sync Views (depends on tables)
  task {
    task_key = "sync_views"
    depends_on {
      task_key = "sync_tables"
    }

    notebook_task {
      notebook_path = "/Repos/production/uc_sync/sync_views"
    }

    new_cluster {
      spark_version = "15.4.x-scala2.12"
      node_type_id  = var.node_type_id
      num_workers   = 1

      azure_attributes {
        availability = "ON_DEMAND_AZURE"
      }

      custom_tags = merge(local.safe_tags, {
        "job"  = "uc-sync"
        "task" = "sync-views"
      })
    }
  }

  # Task 6: Sync Permissions (MUST RUN LAST)
  task {
    task_key = "sync_perms"
    depends_on {
      task_key = "sync_views"
    }

    notebook_task {
      notebook_path = "/Repos/production/uc_sync/sync_perms"
    }

    new_cluster {
      spark_version = "15.4.x-scala2.12"
      node_type_id  = var.node_type_id
      num_workers   = 1

      azure_attributes {
        availability = "ON_DEMAND_AZURE"
      }

      custom_tags = merge(local.safe_tags, {
        "job"  = "uc-sync"
        "task" = "sync-perms"
      })
    }
  }

  email_notifications {
    on_failure = ["data-platform-alerts@bank.internal"]
  }

  # tags omitted — job-level tag keys also conflict with instance pool custom tag keys
}

#
# Job: DR Validation
# Runs in SECONDARY (DR) workspace to validate readiness
#

resource "databricks_job" "dr_validation" {
  name                = "dr-validation-${var.region}"
  max_concurrent_runs = local.dr_validation_max_concurrent

  schedule {
    quartz_cron_expression = "0 0 2 * * ?"  # Daily at 2 AM IST
    timezone_id            = "Asia/Kolkata"
    pause_status           = var.is_active ? "PAUSED" : "UNPAUSED"  # Active in DR workspace
  }

  task {
    task_key = "dr_validation"

    notebook_task {
      notebook_path = "/Repos/production/notebooks/dr_validation"
      base_parameters = {
        run_mode    = "scheduled"
        alert_email = "dr-alerts@bank.internal"
      }
    }

    new_cluster {
      spark_version = "15.4.x-scala2.12"
      node_type_id  = var.node_type_id
      num_workers   = 2

      spark_conf = {
        "spark.databricks.delta.preview.enabled" = "true"
      }

      azure_attributes {
        availability = "ON_DEMAND_AZURE"  # Use on-demand for reliability in DR validation
      }

      custom_tags = merge(local.safe_tags, {
        "job"       = "dr-validation"
        "component" = "job-cluster"
      })
    }

    timeout_seconds = 3600  # 1 hour
  }

  email_notifications {
    on_failure = ["dr-alerts@bank.internal", "data-platform-alerts@bank.internal"]
  }

  # tags omitted — job-level tag keys also conflict with instance pool custom tag keys
}
