output "profile_id" {
  description = "Front Door profile resource ID"
  value       = azurerm_cdn_frontdoor_profile.this.id
}

output "endpoint_id" {
  description = "Front Door endpoint resource ID"
  value       = azurerm_cdn_frontdoor_endpoint.this.id
}

output "endpoint_hostname" {
  description = "Front Door endpoint hostname for DNS configuration"
  value       = azurerm_cdn_frontdoor_endpoint.this.host_name
}

output "origin_group_id" {
  description = "Front Door origin group ID"
  value       = azurerm_cdn_frontdoor_origin_group.databricks.id
}

output "primary_origin_id" {
  description = "Primary origin resource ID"
  value       = azurerm_cdn_frontdoor_origin.primary.id
}

output "secondary_origin_id" {
  description = "Secondary origin resource ID"
  value       = azurerm_cdn_frontdoor_origin.secondary.id
}
