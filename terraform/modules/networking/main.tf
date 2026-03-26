#
# Networking Module
# VNet + NSG + Subnets with Databricks delegation + dedicated PE subnet + Private DNS
#
# BUG FIXED: Removed data "azurerm_resource_group" lookup.
# The RG is created at the environment level (primary/main.tf) and passed in via
# var.resource_group_name + var.region. Using a data source here caused a race condition
# because Terraform ran networking and workspace modules in parallel — the RG didn't
# exist when the data source tried to look it up.
#

resource "azurerm_virtual_network" "this" {
  name                = var.vnet_name
  location            = var.region
  resource_group_name = var.resource_group_name
  address_space       = [var.vnet_address_space]
  tags                = var.tags
}

#
# Network Security Group
# Rules follow Azure Databricks VNet injection requirements:
# https://learn.microsoft.com/en-us/azure/databricks/security/network/classic/udr
#
resource "azurerm_network_security_group" "databricks" {
  name                = "nsg-${var.workspace_name}"
  location            = var.region
  resource_group_name = var.resource_group_name
  tags                = var.tags

  # ── Inbound rules ─────────────────────────────────────────────────────────

  security_rule {
    name                       = "databricks-worker-to-worker-inbound"
    priority                   = 100
    direction                  = "Inbound"
    access                     = "Allow"
    protocol                   = "*"
    source_port_range          = "*"
    destination_port_range     = "*"
    source_address_prefix      = "VirtualNetwork"
    destination_address_prefix = "VirtualNetwork"
  }

  security_rule {
    name                       = "databricks-control-plane-ssh"
    priority                   = 110
    direction                  = "Inbound"
    access                     = "Allow"
    protocol                   = "Tcp"
    source_port_range          = "*"
    destination_port_range     = "22"
    source_address_prefix      = "AzureDatabricks"
    destination_address_prefix = "VirtualNetwork"
  }

  security_rule {
    name                       = "databricks-control-plane-worker-proxy"
    priority                   = 120
    direction                  = "Inbound"
    access                     = "Allow"
    protocol                   = "Tcp"
    source_port_range          = "*"
    destination_port_range     = "5557"
    source_address_prefix      = "AzureDatabricks"
    destination_address_prefix = "VirtualNetwork"
  }

  security_rule {
    name                       = "deny-all-inbound"
    priority                   = 4096
    direction                  = "Inbound"
    access                     = "Deny"
    protocol                   = "*"
    source_port_range          = "*"
    destination_port_range     = "*"
    source_address_prefix      = "*"
    destination_address_prefix = "*"
  }

  # ── Outbound rules ────────────────────────────────────────────────────────

  # ── NPIP-required outbound rules ─────────────────────────────────────────
  # Azure Databricks Network Intent Policy (NPIP) enforces rules BY EXACT NAME.
  # Both rules below must exist with these exact names, destinations and ports.
  # Removing or renaming either one causes ConflictWithNetworkIntentPolicy 400.
  #
  # Rule 1: combined control-plane rule (443 HTTPS + 3306 SQL + 8443-8451 SCC tunnel)
  security_rule {
    name                       = "databricks-worker-to-databricks-webapp"
    priority                   = 100
    direction                  = "Outbound"
    access                     = "Allow"
    protocol                   = "Tcp"
    source_port_range          = "*"
    destination_port_ranges    = ["443", "3306", "8443-8451"]
    source_address_prefix      = "VirtualNetwork"
    destination_address_prefix = "AzureDatabricks"
  }

  # Rule 2: separate SQL rule also required by NPIP (Sql service tag, port 3306)
  security_rule {
    name                       = "databricks-worker-to-sql"
    priority                   = 110
    direction                  = "Outbound"
    access                     = "Allow"
    protocol                   = "Tcp"
    source_port_range          = "*"
    destination_port_range     = "3306"
    source_address_prefix      = "VirtualNetwork"
    destination_address_prefix = "Sql"
  }

  security_rule {
    name                       = "databricks-worker-to-storage"
    priority                   = 120
    direction                  = "Outbound"
    access                     = "Allow"
    protocol                   = "Tcp"
    source_port_range          = "*"
    destination_port_range     = "443"
    source_address_prefix      = "VirtualNetwork"
    destination_address_prefix = "Storage"
  }

  security_rule {
    name                       = "databricks-worker-to-worker-outbound"
    priority                   = 130
    direction                  = "Outbound"
    access                     = "Allow"
    protocol                   = "*"
    source_port_range          = "*"
    destination_port_range     = "*"
    source_address_prefix      = "VirtualNetwork"
    destination_address_prefix = "VirtualNetwork"
  }

  security_rule {
    name                       = "databricks-worker-to-eventhub"
    priority                   = 140
    direction                  = "Outbound"
    access                     = "Allow"
    protocol                   = "Tcp"
    source_port_range          = "*"
    destination_port_range     = "9093"
    source_address_prefix      = "VirtualNetwork"
    destination_address_prefix = "EventHub"
  }

  security_rule {
    name                       = "deny-all-outbound"
    priority                   = 4096
    direction                  = "Outbound"
    access                     = "Deny"
    protocol                   = "*"
    source_port_range          = "*"
    destination_port_range     = "*"
    source_address_prefix      = "*"
    destination_address_prefix = "*"
  }
}

#
# Subnets — Databricks VNet injection requires two delegated subnets
#

resource "azurerm_subnet" "private" {
  name                 = "snet-${var.workspace_name}-private"
  resource_group_name  = var.resource_group_name
  virtual_network_name = azurerm_virtual_network.this.name
  address_prefixes     = [var.private_subnet_cidr]
  service_endpoints    = ["Microsoft.Storage", "Microsoft.KeyVault"]

  delegation {
    name = "databricks-del-private"
    service_delegation {
      name = "Microsoft.Databricks/workspaces"
      actions = [
        "Microsoft.Network/virtualNetworks/subnets/join/action",
        "Microsoft.Network/virtualNetworks/subnets/prepareNetworkPolicies/action",
        "Microsoft.Network/virtualNetworks/subnets/unprepareNetworkPolicies/action",
      ]
    }
  }
}

resource "azurerm_subnet" "public" {
  name                 = "snet-${var.workspace_name}-public"
  resource_group_name  = var.resource_group_name
  virtual_network_name = azurerm_virtual_network.this.name
  address_prefixes     = [var.public_subnet_cidr]
  service_endpoints    = ["Microsoft.Storage", "Microsoft.KeyVault"]

  delegation {
    name = "databricks-del-public"
    service_delegation {
      name = "Microsoft.Databricks/workspaces"
      actions = [
        "Microsoft.Network/virtualNetworks/subnets/join/action",
        "Microsoft.Network/virtualNetworks/subnets/prepareNetworkPolicies/action",
        "Microsoft.Network/virtualNetworks/subnets/unprepareNetworkPolicies/action",
      ]
    }
  }
}

#
# Private Endpoint Subnet — dedicated, NO Databricks delegation
#
# BUG FIXED: Private endpoints cannot be placed in subnets delegated to
# Microsoft.Databricks/workspaces. Azure rejects the PE creation.
# This dedicated subnet has no delegation and supports private endpoints.
#
resource "azurerm_subnet" "private_endpoints" {
  name                 = "snet-${var.workspace_name}-pe"
  resource_group_name  = var.resource_group_name
  virtual_network_name = azurerm_virtual_network.this.name
  address_prefixes     = [var.pe_subnet_cidr]
  service_endpoints    = ["Microsoft.Storage", "Microsoft.KeyVault"]

  # Required: disable network policies so private endpoints can be created in this subnet
  private_endpoint_network_policies = "Disabled"
}

#
# NSG Associations
#
# BUG FIXED: azurerm_databricks_workspace custom_parameters requires
# *_network_security_group_association_id — the ID of this association resource,
# NOT the NSG resource ID. Both are now exported as dedicated outputs.
#

resource "azurerm_subnet_network_security_group_association" "private" {
  subnet_id                 = azurerm_subnet.private.id
  network_security_group_id = azurerm_network_security_group.databricks.id
}

resource "azurerm_subnet_network_security_group_association" "public" {
  subnet_id                 = azurerm_subnet.public.id
  network_security_group_id = azurerm_network_security_group.databricks.id
}

#
# Private DNS Zone for Databricks UI/API private endpoint
#
resource "azurerm_private_dns_zone" "databricks" {
  name                = "privatelink.azuredatabricks.net"
  resource_group_name = var.resource_group_name
  tags                = var.tags
}

resource "azurerm_private_dns_zone_virtual_network_link" "databricks" {
  name                  = "pdnslink-${var.workspace_name}"
  resource_group_name   = var.resource_group_name
  private_dns_zone_name = azurerm_private_dns_zone.databricks.name
  virtual_network_id    = azurerm_virtual_network.this.id
  registration_enabled  = false
  tags                  = var.tags
}
