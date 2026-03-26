# =============================================================================
# Databricks DR Infrastructure — Terraform Automation
#
# Prerequisites (install once on your machine):
#   Windows : winget install GnuWin32.Make  OR  choco install make
#   Windows : winget install Microsoft.AzureCLI
#   Mac/Linux: make + az CLI pre-installed
#
# First-time full setup (run in order):
#   1. az login                         ← authenticate with your personal account
#   2. make prerequisites               ← create SPs + role assignments (needs Owner)
#   3. make prerequisites-env           ← write SP credentials to .env
#   4. make bootstrap                   ← create tfstate storage account
#   5. make deploy-primary              ← deploy Central India workspace
#   6. make deploy-secondary            ← deploy South India DR workspace
#   7. (fill in shared.tfvars with outputs from steps 5 & 6)
#   8. make deploy-shared               ← deploy Front Door
#
# Day-to-day usage:
#   make plan-primary                   ← preview changes
#   make deploy-primary                 ← apply changes
#   make destroy-primary CONFIRM=yes    ← destroy (confirmation required)
# =============================================================================

# ── Shell — force bash on all platforms (Windows: requires Git Bash in PATH) ──
SHELL        := bash
.SHELLFLAGS  := -eo pipefail -c

# Load .env if it exists — exports PRIMARY_SP_CLIENT_ID, etc. as env vars
-include .env
export

# ── Directory Paths ───────────────────────────────────────────────────────────
PREREQ_DIR     := terraform/prerequisites
BOOTSTRAP_DIR  := terraform/bootstrap
PRIMARY_DIR    := terraform/environments/primary
SECONDARY_DIR  := terraform/environments/secondary
SHARED_DIR     := terraform/shared
CONFIG_DIR     := terraform/config

# ── Terraform Flags ───────────────────────────────────────────────────────────
# -input=false prevents interactive prompts (safe for both local and CI/CD)
TF_FLAGS := -input=false

# =============================================================================
# PREREQUISITES — Run once before everything else (requires az login as Owner)
# Creates: Service Principals, role assignments, resource provider registrations
# State : local (terraform/prerequisites/terraform.tfstate) — contains secrets
# =============================================================================
.PHONY: prerequisites
prerequisites:
	@echo "Checking az login status..."
	@az account show --output none || (echo "ERROR: Run 'az login' first." && exit 1)
	terraform -chdir=$(PREREQ_DIR) init
	terraform -chdir=$(PREREQ_DIR) apply $(TF_FLAGS) -auto-approve \
		-var-file=../config/global.tfvars

# Write SP credentials from prerequisites output directly into .env
# Delegates to scripts/write_env.py for cross-platform compatibility.
# Safe to re-run — updates existing keys in-place, never duplicates.
.PHONY: prerequisites-env
prerequisites-env:
	@echo "Reading SP credentials from prerequisites state..."
	python3 scripts/write_env.py $(PREREQ_DIR)

# Show prerequisites outputs (secrets shown as [sensitive] unless redirected)
.PHONY: prerequisites-show
prerequisites-show:
	@terraform -chdir=$(PREREQ_DIR) output

# Rotate SP secrets (run before expiry date shown in prerequisites-show)
.PHONY: prerequisites-rotate
prerequisites-rotate:
	terraform -chdir=$(PREREQ_DIR) apply $(TF_FLAGS) \
		-var-file=../config/global.tfvars \
		-target=time_rotating.sp_secret
	$(MAKE) prerequisites-env

# =============================================================================
# BOOTSTRAP — Run once to create remote state storage
# Reads: config/global.tfvars (subscription_id)
#        config/backend.tfvars (resource_group_name, storage_account_name, container_name)
# Uses local state (intentional — this creates the remote backend itself)
# =============================================================================
.PHONY: bootstrap
bootstrap:
	terraform -chdir=$(BOOTSTRAP_DIR) init
	terraform -chdir=$(BOOTSTRAP_DIR) apply $(TF_FLAGS) -auto-approve \
		-var-file=../config/global.tfvars \
		-var-file=../config/backend.tfvars

# =============================================================================
# PRIMARY — Central India (Active / Production)
# Secrets injected from .env: PRIMARY_SP_CLIENT_ID, PRIMARY_SP_CLIENT_SECRET
# =============================================================================
.PHONY: init-primary
init-primary:
	terraform -chdir=$(PRIMARY_DIR) init $(TF_FLAGS) \
		-backend-config=../../config/backend.tfvars \
		-reconfigure

# Target-specific exports: Make sets these as real env vars before invoking
# any shell — works on Windows cmd.exe, PowerShell, and bash alike.
plan-primary: export TF_VAR_sp_client_id     = $(PRIMARY_SP_CLIENT_ID)
plan-primary: export TF_VAR_sp_client_secret = $(PRIMARY_SP_CLIENT_SECRET)
.PHONY: plan-primary
plan-primary: init-primary
	terraform -chdir=$(PRIMARY_DIR) plan $(TF_FLAGS) \
		-var-file=../../config/global.tfvars \
		-var-file=../../config/primary.tfvars \
		-out=../../.tfplan/primary.tfplan

deploy-primary: export TF_VAR_sp_client_id     = $(PRIMARY_SP_CLIENT_ID)
deploy-primary: export TF_VAR_sp_client_secret = $(PRIMARY_SP_CLIENT_SECRET)
.PHONY: deploy-primary
deploy-primary: init-primary
	terraform -chdir=$(PRIMARY_DIR) apply $(TF_FLAGS) -auto-approve \
		-var-file=../../config/global.tfvars \
		-var-file=../../config/primary.tfvars

.PHONY: output-primary
output-primary:
	@terraform -chdir=$(PRIMARY_DIR) output

destroy-primary: export TF_VAR_sp_client_id     = $(PRIMARY_SP_CLIENT_ID)
destroy-primary: export TF_VAR_sp_client_secret = $(PRIMARY_SP_CLIENT_SECRET)
.PHONY: destroy-primary
destroy-primary:
	$(if $(filter yes,$(CONFIRM)),,$(error Destructive operation. Run: make destroy-primary CONFIRM=yes))
	terraform -chdir=$(PRIMARY_DIR) destroy \
		-var-file=../../config/global.tfvars \
		-var-file=../../config/primary.tfvars

# =============================================================================
# SECONDARY — South India (Passive / DR Standby)
# Secrets injected from .env: SECONDARY_SP_CLIENT_ID, SECONDARY_SP_CLIENT_SECRET
# =============================================================================
.PHONY: init-secondary
init-secondary:
	terraform -chdir=$(SECONDARY_DIR) init $(TF_FLAGS) \
		-backend-config=../../config/backend.tfvars \
		-reconfigure

plan-secondary: export TF_VAR_sp_client_id     = $(SECONDARY_SP_CLIENT_ID)
plan-secondary: export TF_VAR_sp_client_secret = $(SECONDARY_SP_CLIENT_SECRET)
.PHONY: plan-secondary
plan-secondary: init-secondary
	terraform -chdir=$(SECONDARY_DIR) plan $(TF_FLAGS) \
		-var-file=../../config/global.tfvars \
		-var-file=../../config/secondary.tfvars \
		-out=../../.tfplan/secondary.tfplan

deploy-secondary: export TF_VAR_sp_client_id     = $(SECONDARY_SP_CLIENT_ID)
deploy-secondary: export TF_VAR_sp_client_secret = $(SECONDARY_SP_CLIENT_SECRET)
.PHONY: deploy-secondary
deploy-secondary: init-secondary
	terraform -chdir=$(SECONDARY_DIR) apply $(TF_FLAGS) -auto-approve \
		-var-file=../../config/global.tfvars \
		-var-file=../../config/secondary.tfvars

.PHONY: output-secondary
output-secondary:
	@terraform -chdir=$(SECONDARY_DIR) output

destroy-secondary: export TF_VAR_sp_client_id     = $(SECONDARY_SP_CLIENT_ID)
destroy-secondary: export TF_VAR_sp_client_secret = $(SECONDARY_SP_CLIENT_SECRET)
.PHONY: destroy-secondary
destroy-secondary:
	$(if $(filter yes,$(CONFIRM)),,$(error Destructive operation. Run: make destroy-secondary CONFIRM=yes))
	terraform -chdir=$(SECONDARY_DIR) destroy \
		-var-file=../../config/global.tfvars \
		-var-file=../../config/secondary.tfvars

# =============================================================================
# SHARED — Front Door + Cross-workspace Key Vault policies
# Run AFTER primary and secondary are deployed.
# Uses primary SP credentials (active environment).
# =============================================================================
.PHONY: init-shared
init-shared:
	terraform -chdir=$(SHARED_DIR) init $(TF_FLAGS) \
		-backend-config=../config/backend.tfvars \
		-reconfigure

plan-shared: export TF_VAR_sp_client_id     = $(PRIMARY_SP_CLIENT_ID)
plan-shared: export TF_VAR_sp_client_secret = $(PRIMARY_SP_CLIENT_SECRET)
.PHONY: plan-shared
plan-shared: init-shared
	terraform -chdir=$(SHARED_DIR) plan $(TF_FLAGS) \
		-var-file=../config/global.tfvars \
		-var-file=../config/shared.tfvars \
		-out=../.tfplan/shared.tfplan

deploy-shared: export TF_VAR_sp_client_id     = $(PRIMARY_SP_CLIENT_ID)
deploy-shared: export TF_VAR_sp_client_secret = $(PRIMARY_SP_CLIENT_SECRET)
.PHONY: deploy-shared
deploy-shared: init-shared
	terraform -chdir=$(SHARED_DIR) apply $(TF_FLAGS) -auto-approve \
		-var-file=../config/global.tfvars \
		-var-file=../config/shared.tfvars

.PHONY: output-shared
output-shared:
	@terraform -chdir=$(SHARED_DIR) output

destroy-shared: export TF_VAR_sp_client_id     = $(PRIMARY_SP_CLIENT_ID)
destroy-shared: export TF_VAR_sp_client_secret = $(PRIMARY_SP_CLIENT_SECRET)
.PHONY: destroy-shared
destroy-shared:
	$(if $(filter yes,$(CONFIRM)),,$(error Destructive operation. Run: make destroy-shared CONFIRM=yes))
	terraform -chdir=$(SHARED_DIR) destroy \
		-var-file=../config/global.tfvars \
		-var-file=../config/shared.tfvars

# =============================================================================
# COMPOSITE — Deploy full stack in the correct order
# =============================================================================
.PHONY: deploy-all
deploy-all: deploy-primary deploy-secondary
	@echo ""
	@echo "Primary and secondary deployed."
	@echo "Next: fill in workspace_url and keyvault_id in terraform/config/shared.tfvars"
	@echo "Then: make deploy-shared"

# =============================================================================
# HELP
# =============================================================================
.PHONY: help
help:
	@echo ""
	@echo "Databricks DR — Terraform Makefile"
	@echo "────────────────────────────────────────────────────────────"
	@echo "  prerequisites       Create SPs + role assignments (once, needs az login)"
	@echo "  prerequisites-env   Write SP credentials from state to .env"
	@echo "  prerequisites-show  Show prerequisites outputs"
	@echo "  prerequisites-rotate Rotate SP secrets before expiry"
	@echo ""
	@echo "  bootstrap           Create remote tfstate storage (once)"
	@echo ""
	@echo "  plan-primary        Plan primary (Central India)"
	@echo "  deploy-primary      Apply primary (Central India)"
	@echo "  output-primary      Show primary outputs"
	@echo "  destroy-primary     Destroy primary  [CONFIRM=yes required]"
	@echo ""
	@echo "  plan-secondary      Plan secondary (South India DR)"
	@echo "  deploy-secondary    Apply secondary (South India DR)"
	@echo "  output-secondary    Show secondary outputs"
	@echo "  destroy-secondary   Destroy secondary [CONFIRM=yes required]"
	@echo ""
	@echo "  plan-shared         Plan shared (Front Door)"
	@echo "  deploy-shared       Apply shared (Front Door)"
	@echo "  output-shared       Show shared outputs"
	@echo "  destroy-shared      Destroy shared   [CONFIRM=yes required]"
	@echo ""
	@echo "  deploy-all          Deploy primary + secondary in order"
	@echo "────────────────────────────────────────────────────────────"
	@echo ""

.DEFAULT_GOAL := help
