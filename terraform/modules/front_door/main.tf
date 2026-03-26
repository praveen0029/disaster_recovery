#
# Front Door Module
# Azure CDN Front Door for global traffic routing between primary/DR workspaces
# Active-Passive configuration: primary priority=1, secondary priority=2
# Failover is MANUAL - humans update routing during disaster
#

locals {
  # Strip https:// prefix if present
  primary_host   = replace(replace(var.primary_workspace_url, "https://", ""), "/", "")
  secondary_host = replace(replace(var.secondary_workspace_url, "https://", ""), "/", "")
}

#
# Front Door Profile (Standard_AzureFrontDoor supports global load balancing)
#

resource "azurerm_cdn_frontdoor_profile" "this" {
  name                     = var.front_door_name
  resource_group_name      = var.resource_group_name
  sku_name                 = "Premium_AzureFrontDoor"  # Premium for WAF and private link
  response_timeout_seconds = 120

  tags = var.tags
}

#
# Front Door Endpoint
#

resource "azurerm_cdn_frontdoor_endpoint" "this" {
  name                     = "ep-${var.front_door_name}"
  cdn_frontdoor_profile_id = azurerm_cdn_frontdoor_profile.this.id
  enabled                  = true

  tags = var.tags
}

#
# Origin Group with health probes
#

resource "azurerm_cdn_frontdoor_origin_group" "databricks" {
  name                     = "og-databricks"
  cdn_frontdoor_profile_id = azurerm_cdn_frontdoor_profile.this.id

  # Active-passive: restore traffic to primary as soon as it's healthy
  restore_traffic_time_to_healed_or_new_endpoint_in_minutes = 10

  health_probe {
    interval_in_seconds = 30
    path                = "/aad/auth"  # Databricks auth endpoint for health checks
    protocol            = "Https"
    request_type        = "HEAD"
  }

  load_balancing {
    additional_latency_in_milliseconds = 50
    sample_size                        = 4
    successful_samples_required        = 3
  }
}

#
# Primary Origin - Central India (Priority 1 = active)
#

resource "azurerm_cdn_frontdoor_origin" "primary" {
  name                          = "origin-primary-centralindia"
  cdn_frontdoor_origin_group_id = azurerm_cdn_frontdoor_origin_group.databricks.id
  enabled                       = true

  host_name          = local.primary_host
  http_port          = 80
  https_port         = 443
  origin_host_header = local.primary_host
  priority           = 1      # Highest priority - handles all traffic normally
  weight             = 1000
  certificate_name_check_enabled = true
}

#
# Secondary Origin - South India (Priority 2 = standby/DR)
# DISABLED by default - enabled during failover via API/CLI
#

resource "azurerm_cdn_frontdoor_origin" "secondary" {
  name                          = "origin-secondary-southindia"
  cdn_frontdoor_origin_group_id = azurerm_cdn_frontdoor_origin_group.databricks.id
  enabled                       = false  # Disabled until failover is triggered

  host_name          = local.secondary_host
  http_port          = 80
  https_port         = 443
  origin_host_header = local.secondary_host
  priority           = 2      # Lower priority - only used when primary is unavailable
  weight             = 1000
  certificate_name_check_enabled = true

  lifecycle {
    # During failover, the enabled state will be changed by the failover script
    # Terraform should not revert this during routine applies
    ignore_changes = [enabled]
  }
}

#
# Rule Set for path rewriting
#

resource "azurerm_cdn_frontdoor_rule_set" "databricks_rules" {
  name                     = "DatabricksRules"
  cdn_frontdoor_profile_id = azurerm_cdn_frontdoor_profile.this.id
}

resource "azurerm_cdn_frontdoor_rule" "warehouse_path_rewrite" {
  name                      = "WarehousePathPassthrough"
  cdn_frontdoor_rule_set_id = azurerm_cdn_frontdoor_rule_set.databricks_rules.id
  order                     = 1
  behavior_on_match         = "Continue"

  conditions {
    url_path_condition {
      operator         = "BeginsWith"
      negate_condition = false
      match_values     = ["/warehouse/"]
      transforms       = ["Lowercase"]
    }
  }

  actions {
    url_rewrite_action {
      source_pattern          = "/warehouse/"
      destination             = "/warehouse/"
      preserve_unmatched_path = true
    }
  }
}

#
# Front Door Route
#

resource "azurerm_cdn_frontdoor_route" "default" {
  name                          = "route-databricks"
  cdn_frontdoor_endpoint_id     = azurerm_cdn_frontdoor_endpoint.this.id
  cdn_frontdoor_origin_group_id = azurerm_cdn_frontdoor_origin_group.databricks.id
  cdn_frontdoor_origin_ids      = [
    azurerm_cdn_frontdoor_origin.primary.id,
    azurerm_cdn_frontdoor_origin.secondary.id
  ]

  cdn_frontdoor_rule_set_ids = [azurerm_cdn_frontdoor_rule_set.databricks_rules.id]

  supported_protocols    = ["Http", "Https"]
  patterns_to_match      = ["/*"]
  forwarding_protocol    = "HttpsOnly"
  https_redirect_enabled = true
  link_to_default_domain = true

  cache {
    query_string_caching_behavior = "IgnoreQueryString"
    compression_enabled           = false
  }
}
