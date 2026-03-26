variable "resource_group_name" {
  description = "Name of the Azure Resource Group"
  type        = string
}

variable "region" {
  description = "Azure region"
  type        = string
}

variable "workspace_name" {
  description = "Name of the Databricks workspace"
  type        = string
}

variable "adls_account_name" {
  description = "Name of the ADLS Gen2 storage account"
  type        = string
}

variable "private_subnet_id" {
  description = "Private subnet resource ID for VNet injection"
  type        = string
}

variable "public_subnet_id" {
  description = "Public subnet resource ID for VNet injection"
  type        = string
}

variable "private_subnet_name" {
  description = "Private subnet name"
  type        = string
}

variable "public_subnet_name" {
  description = "Public subnet name"
  type        = string
}

variable "vnet_id" {
  description = "Virtual Network resource ID"
  type        = string
}

# BUG FIX: azurerm_databricks_workspace custom_parameters requires the
# azurerm_subnet_network_security_group_association resource ID — not the NSG ID.
variable "private_nsg_association_id" {
  description = "Resource ID of azurerm_subnet_network_security_group_association for the private subnet"
  type        = string
}

variable "public_nsg_association_id" {
  description = "Resource ID of azurerm_subnet_network_security_group_association for the public subnet"
  type        = string
}

# BUG FIX: Private endpoints must be placed in a non-delegated subnet.
# The Databricks-delegated private/public subnets reject PE creation.
variable "pe_subnet_id" {
  description = "Resource ID of the dedicated private endpoint subnet (no Databricks delegation)"
  type        = string
}

variable "tags" {
  description = "Tags to apply to all resources"
  type        = map(string)
  default     = {}
}
