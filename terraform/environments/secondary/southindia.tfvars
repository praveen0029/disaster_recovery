# South India - Secondary (Passive DR) Environment
# IMPORTANT: South India does NOT support Serverless SQL Warehouses,
# Serverless Workflows, or Serverless Compute.
# All compute resources use Classic/PRO types.
#  Compliance: DR region must be within India geography.

region              = "southindia"
is_active           = false
warehouse_type      = "PRO"   # Serverless NOT available in South India
node_type_id        = "Standard_DS3_v2"
vnet_address_space  = "10.1.0.0/16"
private_subnet_cidr = "10.1.1.0/24"
public_subnet_cidr  = "10.1.2.0/24"
workspace_name      = "adb-southindia-dr"
resource_group_name = "databricks-dr-rg"
adls_account_name   = "adlssilake"
keyvault_name       = "kv-si-dr"
metastore_name      = "uc-metastore-dr"

tags = {
  environment        = "production"
  region             = "southindia"
  dr_role            = "secondary"
  managed_by         = "terraform"
  business_unit      = "data-platform"
  compliance         = ""
  cost_center        = "engineering"
  data_classification = "confidential"
}
