"""
Sync Databricks secret scope definitions and ACLs from primary to secondary.

What is synced:
  - Secret scope definitions (Azure Key Vault-backed and Databricks-native)
  - Scope-level ACLs (READ / WRITE / MANAGE permissions per principal)

What is NOT synced:
  - Secret values — the Databricks API is write-only for secrets.
    AKV-backed scopes automatically read from the mapped secondary Key Vault.
    Databricks-native secret values must be populated separately.

AKV scope remapping:
  Primary KV DNS name  → replaced with SECONDARY_KEYVAULT_DNS_NAME env var
  Primary KV resource ID → replaced with SECONDARY_KEYVAULT_RESOURCE_ID env var

Env vars required for AKV remapping:
  PRIMARY_KEYVAULT_DNS_NAME      e.g. https://kv-ci-pri-01.vault.azure.net/
  SECONDARY_KEYVAULT_DNS_NAME    e.g. https://kv-si-sec-01.vault.azure.net/
  PRIMARY_KEYVAULT_RESOURCE_ID   ARM resource ID of primary KV
  SECONDARY_KEYVAULT_RESOURCE_ID ARM resource ID of secondary KV
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.workspace import (
    AclItem,
    AclPermission,
    AzureKeyVaultSecretScopeMetadata,
    ScopeBackendType,
    SecretScope,
)

from utils.logger import get_logger, new_correlation_id
from utils.retry import exponential_backoff_retry

logger = get_logger("sync_secret_scopes")


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

@dataclass
class SyncReport:
    component: str = "sync_secret_scopes"
    scopes_created: int = 0
    scopes_deleted: int = 0
    scopes_skipped: int = 0
    scopes_failed: int = 0
    acls_synced: int = 0
    acls_failed: int = 0
    errors: List[str] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return self.scopes_failed == 0 and self.acls_failed == 0

    def to_dict(self) -> dict:
        return {
            "component": self.component,
            "scopes_created": self.scopes_created,
            "scopes_deleted": self.scopes_deleted,
            "scopes_skipped": self.scopes_skipped,
            "scopes_failed": self.scopes_failed,
            "acls_synced": self.acls_synced,
            "acls_failed": self.acls_failed,
            "success": self.success,
            "error_count": len(self.errors),
        }


# ---------------------------------------------------------------------------
# AKV metadata remapping
# ---------------------------------------------------------------------------

def _remap_keyvault_metadata(meta: AzureKeyVaultSecretScopeMetadata) -> AzureKeyVaultSecretScopeMetadata:
    """
    Replace primary Key Vault DNS name and resource ID with secondary equivalents.
    Falls back to original values if env vars are not set.
    """
    primary_dns = os.getenv("PRIMARY_KEYVAULT_DNS_NAME", "").rstrip("/")
    secondary_dns = os.getenv("SECONDARY_KEYVAULT_DNS_NAME", "").rstrip("/")
    primary_rid = os.getenv("PRIMARY_KEYVAULT_RESOURCE_ID", "")
    secondary_rid = os.getenv("SECONDARY_KEYVAULT_RESOURCE_ID", "")

    dns_name = meta.dns_name or ""
    resource_id = meta.resource_id or ""

    if primary_dns and secondary_dns and primary_dns.lower() in dns_name.lower():
        dns_name = dns_name.lower().replace(primary_dns.lower(), secondary_dns)

    if primary_rid and secondary_rid and primary_rid.lower() in resource_id.lower():
        resource_id = resource_id.lower().replace(primary_rid.lower(), secondary_rid)

    return AzureKeyVaultSecretScopeMetadata(
        dns_name=dns_name or secondary_dns,
        resource_id=resource_id or secondary_rid,
    )


# ---------------------------------------------------------------------------
# Scope sync
# ---------------------------------------------------------------------------

@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _create_scope(ws: WorkspaceClient, scope: SecretScope) -> None:
    """Create a secret scope in the target workspace."""
    backend_type = scope.backend_type

    if backend_type == ScopeBackendType.AZURE_KEYVAULT:
        meta = scope.keyvault_metadata
        if not meta:
            raise ValueError(f"Scope '{scope.name}' is AKV-backed but has no keyvault_metadata")

        remapped = _remap_keyvault_metadata(meta)
        ws.secrets.create_scope(
            scope=scope.name,
            scope_backend_type=ScopeBackendType.AZURE_KEYVAULT,
            backend_azure_keyvault=remapped,
            initial_manage_principal="users",
        )
    else:
        # DATABRICKS backend — create scope only (no values can be copied)
        ws.secrets.create_scope(
            scope=scope.name,
            initial_manage_principal="users",
        )


def _sync_scopes(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    report: SyncReport,
) -> None:
    primary_scopes: Dict[str, SecretScope] = {
        s.name: s
        for s in primary_ws.secrets.list_scopes()
        if s.name
    }
    secondary_scopes: Dict[str, SecretScope] = {
        s.name: s
        for s in secondary_ws.secrets.list_scopes()
        if s.name
    }

    # Create missing
    for name in set(primary_scopes) - set(secondary_scopes):
        scope = primary_scopes[name]
        try:
            _create_scope(secondary_ws, scope)
            report.scopes_created += 1
            logger.info("Created secret scope", name=name, backend=str(scope.backend_type))
        except Exception as exc:
            msg = f"Failed to create secret scope '{name}': {exc}"
            logger.error(msg)
            report.scopes_failed += 1
            report.errors.append(msg)

    # Delete removed
    for name in set(secondary_scopes) - set(primary_scopes):
        try:
            secondary_ws.secrets.delete_scope(scope=name)
            report.scopes_deleted += 1
            logger.info("Deleted secret scope", name=name)
        except Exception as exc:
            msg = f"Failed to delete secret scope '{name}': {exc}"
            logger.warning(msg)
            report.errors.append(msg)

    report.scopes_skipped += len(set(primary_scopes) & set(secondary_scopes))


# ---------------------------------------------------------------------------
# ACL sync
# ---------------------------------------------------------------------------

@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _get_acls(ws: WorkspaceClient, scope: str) -> List[AclItem]:
    return list(ws.secrets.list_acls(scope=scope))


def _sync_scope_acls(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    scope_name: str,
    report: SyncReport,
) -> None:
    """Sync ACLs for a single scope. Secondary ACLs not in primary are removed."""
    try:
        primary_acls = _get_acls(primary_ws, scope_name)
    except Exception as exc:
        logger.warning("Failed to list primary ACLs", scope=scope_name, error=str(exc))
        return

    try:
        secondary_acls_existing = {
            a.principal: a
            for a in _get_acls(secondary_ws, scope_name)
            if a.principal
        }
    except Exception:
        secondary_acls_existing = {}

    primary_by_principal: Dict[str, AclItem] = {
        a.principal: a
        for a in primary_acls
        if a.principal
    }

    # Add / update missing ACLs
    for principal, acl in primary_by_principal.items():
        existing = secondary_acls_existing.get(principal)
        if existing and existing.permission == acl.permission:
            continue  # already correct
        try:
            secondary_ws.secrets.put_acl(
                scope=scope_name,
                principal=principal,
                permission=acl.permission,
            )
            report.acls_synced += 1
        except Exception as exc:
            msg = f"Failed to set ACL for '{principal}' on scope '{scope_name}': {exc}"
            logger.warning(msg)
            report.acls_failed += 1
            report.errors.append(msg)

    # Remove ACLs that no longer exist in primary
    for principal in set(secondary_acls_existing) - set(primary_by_principal):
        try:
            secondary_ws.secrets.delete_acl(scope=scope_name, principal=principal)
        except Exception as exc:
            logger.debug("Failed to remove ACL", scope=scope_name, principal=principal, error=str(exc))


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------

def sync_secret_scopes(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    correlation_id: Optional[str] = None,
) -> SyncReport:
    """
    Sync secret scope definitions and ACLs from primary to secondary.

    Args:
        primary_ws: Source workspace.
        secondary_ws: Target workspace.
        correlation_id: Run correlation ID.

    Returns:
        SyncReport with scope and ACL counts.
    """
    cid = correlation_id or new_correlation_id()
    report = SyncReport()
    logger.info("Starting secret scope sync", correlation_id=cid)

    _sync_scopes(primary_ws, secondary_ws, report)

    # Sync ACLs for all scopes that exist in secondary after create/skip
    secondary_scope_names = {
        s.name
        for s in secondary_ws.secrets.list_scopes()
        if s.name
    }
    primary_scope_names = {
        s.name
        for s in primary_ws.secrets.list_scopes()
        if s.name
    }
    for scope_name in primary_scope_names & secondary_scope_names:
        _sync_scope_acls(primary_ws, secondary_ws, scope_name, report)

    logger.info(
        "Secret scope sync complete",
        correlation_id=cid,
        **{k: v for k, v in report.to_dict().items() if k not in ("errors", "component")},
    )
    return report


def run_sync(correlation_id: Optional[str] = None) -> SyncReport:
    """Standalone entry point."""
    from utils.logger import initialize_logging
    from utils.workspace_client import DualWorkspaceClient
    initialize_logging()

    client = DualWorkspaceClient.from_env()
    health = client.health_check()
    if not all(health.values()):
        raise RuntimeError(f"Health check failed: {[k for k, v in health.items() if not v]}")

    return sync_secret_scopes(client.primary, client.secondary, correlation_id)


if __name__ == "__main__":
    import sys
    from utils.logger import initialize_logging
    initialize_logging()
    try:
        report = run_sync()
        print(f"Secret scope sync complete: {report.to_dict()}")
        sys.exit(0 if report.success else 1)
    except Exception as e:
        logger.error("Secret scope sync failed", error=str(e), exc_info=True)
        sys.exit(2)
