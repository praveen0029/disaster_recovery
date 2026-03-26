# Central India - Primary (Active) Environment
#  Compliance: Production workloads run here

region              = "centralindia"
is_active           = true
warehouse_type      = "PRO"
node_type_id        = "Standard_DS3_v2"
vnet_address_space  = "10.0.0.0/16"
private_subnet_cidr = "10.0.1.0/24"
public_subnet_cidr  = "10.0.2.0/24"
workspace_name      = "adb-centralindia-primary"
resource_group_name = "databricks_rg"
adls_account_name   = "adlscilake"
keyvault_name       = "kv-ci-primary"
metastore_name      = "uc-metastore-primary"

tags = {
  environment        = "production"
  region             = "centralindia"
  dr_role            = "primary"
  managed_by         = "terraform"
  business_unit      = "data-platform"
  compliance         = ""
  cost_center        = "engineering"
  data_classification = "confidential"
}
