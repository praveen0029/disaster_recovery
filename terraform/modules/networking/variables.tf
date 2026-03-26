variable "resource_group_name" {
  description = "Name of the resource group"
  type        = string
}

variable "region" {
  description = "Azure region"
  type        = string
}

variable "vnet_name" {
  description = "Name of the Virtual Network"
  type        = string
}

variable "vnet_address_space" {
  description = "CIDR block for the VNet"
  type        = string
}

variable "private_subnet_cidr" {
  description = "CIDR block for the private (no-public-ip) subnet"
  type        = string
}

variable "public_subnet_cidr" {
  description = "CIDR block for the public subnet"
  type        = string
}

variable "workspace_name" {
  description = "Databricks workspace name (used for resource naming)"
  type        = string
}

variable "pe_subnet_cidr" {
  description = "CIDR block for the dedicated private endpoint subnet (must not overlap with private/public subnets, no Databricks delegation)"
  type        = string
}

variable "tags" {
  description = "Tags to apply to all resources"
  type        = map(string)
  default     = {}
}
