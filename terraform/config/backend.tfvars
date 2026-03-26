# =============================================================================
# TERRAFORM BACKEND — Remote State Storage
#
# Used in TWO ways (both reference the same file):
#
#   1. Bootstrap (creates the storage):
#      terraform apply -var-file=../config/backend.tfvars
#
#   2. All other environments (points to the storage):
#      terraform init -backend-config=../../config/backend.tfvars
#
# The per-environment state key lives in each providers.tf backend block.
# Only storage connection details live here.
# =============================================================================

resource_group_name  = "primary-rg"
storage_account_name = "primaryaccountdbdr"
container_name       = "primarycontainer"
