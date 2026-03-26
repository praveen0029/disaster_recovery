output "vnet_id" {
  description = "Virtual Network resource ID"
  value       = azurerm_virtual_network.this.id
}

output "vnet_name" {
  description = "Virtual Network name"
  value       = azurerm_virtual_network.this.name
}

output "private_subnet_id" {
  description = "Private subnet resource ID (Databricks-delegated)"
  value       = azurerm_subnet.private.id
}

output "private_subnet_name" {
  description = "Private subnet name"
  value       = azurerm_subnet.private.name
}

output "public_subnet_id" {
  description = "Public subnet resource ID (Databricks-delegated)"
  value       = azurerm_subnet.public.id
}

output "public_subnet_name" {
  description = "Public subnet name"
  value       = azurerm_subnet.public.name
}

output "pe_subnet_id" {
  description = "Private endpoint subnet resource ID (no delegation — required for PE placement)"
  value       = azurerm_subnet.private_endpoints.id
}

# BUG FIX: azurerm_databricks_workspace custom_parameters requires the
# azurerm_subnet_network_security_group_association resource ID here —
# NOT the NSG resource ID. These are now exported as dedicated outputs.
output "private_nsg_association_id" {
  description = "NSG association resource ID for the private subnet — used in azurerm_databricks_workspace custom_parameters"
  value       = azurerm_subnet_network_security_group_association.private.id
}

output "public_nsg_association_id" {
  description = "NSG association resource ID for the public subnet — used in azurerm_databricks_workspace custom_parameters"
  value       = azurerm_subnet_network_security_group_association.public.id
}

output "private_dns_zone_id" {
  description = "Private DNS Zone resource ID for Databricks"
  value       = azurerm_private_dns_zone.databricks.id
}
