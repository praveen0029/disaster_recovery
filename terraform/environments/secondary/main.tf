#
# Secondary Environment — South India (Passive / DR Standby)
#
# IMPORTANT CONSTRAINTS for South India:
#   - NO Serverless SQL Warehouses (use PRO)
#   - NO Serverless Workflows
#   - NO Serverless Compute
#   - Separate Unity Catalog metastore (UC metastores are regional)
#   - is_active = false (passive DR state)
#
# BUG FIXED: Resource Group is now created here at the environment level.
# See primary/main.tf for full explanation.
#

resource "azurerm_resource_group" "this" {
  name     = var.resource_group_name
  location = var.region
  tags     = var.tags
}

module "networking" {
  source = "../../modules/networking"

  resource_group_name = azurerm_resource_group.this.name
  region              = azurerm_resource_group.this.location
  vnet_name           = "vnet-adb-${var.region}"
  vnet_address_space  = var.vnet_address_space
  private_subnet_cidr = var.private_subnet_cidr
  public_subnet_cidr  = var.public_subnet_cidr
  pe_subnet_cidr      = var.pe_subnet_cidr
  workspace_name      = var.workspace_name
  tags                = var.tags
}

module "workspace" {
  source = "../../modules/workspace"

  resource_group_name        = azurerm_resource_group.this.name
  region                     = azurerm_resource_group.this.location
  workspace_name             = var.workspace_name
  adls_account_name          = var.adls_account_name
  private_subnet_id          = module.networking.private_subnet_id
  public_subnet_id           = module.networking.public_subnet_id
  private_subnet_name        = module.networking.private_subnet_name
  public_subnet_name         = module.networking.public_subnet_name
  vnet_id                    = module.networking.vnet_id
  # BUG FIXED: pass NSG association IDs, not the NSG ID
  private_nsg_association_id = module.networking.private_nsg_association_id
  public_nsg_association_id  = module.networking.public_nsg_association_id
  # BUG FIXED: use dedicated PE subnet (no Databricks delegation)
  pe_subnet_id               = module.networking.pe_subnet_id
  tags                       = var.tags
}

module "secrets" {
  source = "../../modules/secrets"

  resource_group_name = azurerm_resource_group.this.name
  region              = azurerm_resource_group.this.location
  keyvault_name       = var.keyvault_name
  tenant_id           = var.tenant_id
  sp_client_id        = var.sp_client_id
  managed_identity_id = module.workspace.managed_identity_principal_id
  workspace_url       = module.workspace.workspace_url
  tags                = var.tags
  # No depends_on here — workspace dependency captured via variable references above.
}

module "unity_catalog" {
  source = "../../modules/unity_catalog"

  # Each region requires its own metastore — UC metastores are regional
  metastore_name      = var.metastore_name
  metastore_id        = var.metastore_id
  region              = var.region
  adls_account_name   = var.adls_account_name
  access_connector_id = module.workspace.access_connector_id
  managed_identity_id = module.workspace.managed_identity_id
  workspace_id        = module.workspace.workspace_numeric_id
  admin_user          = var.admin_user
  tags                = var.tags

  providers = {
    databricks.workspace = databricks
    databricks.mws       = databricks.mws
  }

  depends_on = [module.workspace, module.secrets]
}

module "compute" {
  source = "../../modules/compute"

  region       = var.region
  is_active    = var.is_active
  node_type_id = var.node_type_id
  # NOTE: South India does NOT support Serverless Compute
  tags = var.tags

  depends_on = [module.unity_catalog]
}

module "sql_warehouses" {
  source = "../../modules/sql_warehouses"

  region           = var.region
  is_active        = var.is_active
  warehouse_type   = var.warehouse_type   # PRO/CLASSIC — Serverless not available in South India
  # Skip warehouse creation in passive DR workspace — South India has VM capacity
  # constraints that cause 20-minute timeouts. Create the warehouse post-failover.
  create_warehouse = false
  tags             = var.tags

  depends_on = [module.unity_catalog]
}

module "jobs" {
  source = "../../modules/jobs"

  region           = var.region
  is_active        = var.is_active
  instance_pool_id = module.compute.instance_pool_id
  node_type_id     = var.node_type_id
  # NOTE: South India does NOT support Serverless Workflows
  tags = var.tags

  depends_on = [module.compute, module.unity_catalog]
}

module "identity" {
  source = "../../modules/identity"

  region            = var.region
  sp_client_id      = var.sp_client_id
  admin_user        = var.admin_user
  instance_pool_id  = module.compute.instance_pool_id
  cluster_policy_id = module.compute.cluster_policy_id
  sql_warehouse_id  = module.sql_warehouses.warehouse_id
  tags              = var.tags

  depends_on = [module.compute, module.sql_warehouses]
}
