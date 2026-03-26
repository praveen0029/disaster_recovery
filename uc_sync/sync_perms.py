"""
Sync Unity Catalog grants/permissions from primary to secondary workspace.

MUST RUN LAST - all objects (catalogs, schemas, tables, views, external locations,
storage credentials) must exist in secondary before permissions can be applied.

- Syncs grants for: catalogs, schemas, tables, external locations, storage credentials
- Uses SHOW GRANTS ON <object> to enumerate current grants
- Maps service principal IDs if they differ between workspaces
- Does NOT sync workspace-level permissions (handled by Terraform identity module)
"""

from __future__ import annotations

import sys
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import (
    CatalogInfo, SchemaInfo, TableInfo, TableType,
    SecurableType, PermissionsChange, Privilege, PrivilegeAssignment,
)

from utils.logger import get_logger, new_correlation_id
from utils.retry import exponential_backoff_retry
from utils.workspace_client import DualWorkspaceClient

logger = get_logger("sync_perms")

EXCLUDED_CATALOGS: Set[str] = {
    "system", "__databricks_internal", "hive_metastore", "samples", "main"
}
EXCLUDED_SCHEMAS: Set[str] = {"information_schema"}

# Principals to skip (system principals)
SKIP_PRINCIPALS: Set[str] = {"System user", "databricks"}


@dataclass
class SyncReport:
    component: str = "sync_perms"
    grants_applied: int = 0
    grants_skipped: int = 0
    grants_failed: int = 0
    objects_processed: int = 0
    errors: List[str] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return self.grants_failed == 0

    def to_dict(self) -> dict:
        return {
            "component": self.component,
            "grants_applied": self.grants_applied,
            "grants_skipped": self.grants_skipped,
            "grants_failed": self.grants_failed,
            "objects_processed": self.objects_processed,
            "success": self.success,
            "error_count": len(self.errors),
        }


def _build_sp_id_mapping(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
) -> Dict[str, str]:
    """
    Build a mapping of primary SP application IDs to secondary SP IDs.

    Service principals may have different internal IDs across workspaces,
    but should share the same Azure Application ID (client_id).

    Args:
        primary_ws: Primary workspace client.
        secondary_ws: Secondary workspace client.

    Returns:
        Dict mapping primary SP display_name -> secondary SP display_name.
        (Application IDs are the stable identifier across workspaces.)
    """
    mapping: Dict[str, str] = {}

    try:
        primary_sps = {
            sp.application_id: sp.display_name
            for sp in primary_ws.service_principals.list()
            if sp.application_id
        }
        secondary_sps = {
            sp.application_id: sp.display_name
            for sp in secondary_ws.service_principals.list()
            if sp.application_id
        }

        for app_id, primary_name in primary_sps.items():
            if app_id in secondary_sps and primary_name != secondary_sps[app_id]:
                mapping[primary_name] = secondary_sps[app_id]
                logger.debug(
                    "SP name mapping added",
                    primary=primary_name,
                    secondary=secondary_sps[app_id],
                )
    except Exception as exc:
        logger.warning("Failed to build SP ID mapping", error=str(exc))

    return mapping


def _map_principal(principal: str, sp_mapping: Dict[str, str]) -> str:
    """Map a primary principal name to its secondary equivalent if different."""
    return sp_mapping.get(principal, principal)


@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _get_grants(
    ws: WorkspaceClient,
    securable_type: SecurableType,
    full_name: str,
) -> List[PrivilegeAssignment]:
    """
    Get existing grants for a securable object.

    Args:
        ws: Workspace client.
        securable_type: Type of securable (CATALOG, SCHEMA, TABLE, etc.)
        full_name: Fully-qualified name of the object.

    Returns:
        List of PrivilegeAssignment objects.
    """
    try:
        result = ws.grants.get(securable_type=securable_type, full_name=full_name)
        return result.privilege_assignments or []
    except Exception as exc:
        logger.debug(
            "Could not get grants (object may not exist in secondary yet)",
            object=full_name,
            error=str(exc),
        )
        return []


@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _apply_grants(
    ws: WorkspaceClient,
    securable_type: SecurableType,
    full_name: str,
    assignments: List[PrivilegeAssignment],
) -> int:
    """
    Apply a list of privilege assignments to an object in secondary.

    Args:
        ws: Secondary workspace client.
        securable_type: Type of securable.
        full_name: Fully-qualified object name.
        assignments: Privilege assignments to apply.

    Returns:
        Number of grants applied.
    """
    if not assignments:
        return 0

    changes = [
        PermissionsChange(
            principal=assignment.principal,
            add=assignment.privileges or [],
        )
        for assignment in assignments
        if assignment.principal and assignment.principal not in SKIP_PRINCIPALS
    ]

    if not changes:
        return 0

    ws.grants.update(
        securable_type=securable_type,
        full_name=full_name,
        changes=changes,
    )
    return len(changes)


def _sync_catalog_grants(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    catalog_name: str,
    sp_mapping: Dict[str, str],
    report: SyncReport,
) -> None:
    """Sync grants for a single catalog."""
    primary_grants = _get_grants(primary_ws, SecurableType.CATALOG, catalog_name)
    if not primary_grants:
        return

    # Map principal IDs
    mapped = [
        PrivilegeAssignment(
            principal=_map_principal(g.principal, sp_mapping),
            privileges=g.privileges,
        )
        for g in primary_grants
        if g.principal
    ]

    try:
        count = _apply_grants(secondary_ws, SecurableType.CATALOG, catalog_name, mapped)
        report.grants_applied += count
        report.objects_processed += 1
        logger.debug("Applied catalog grants", catalog=catalog_name, count=count)
    except Exception as exc:
        msg = f"Failed to apply grants for catalog '{catalog_name}': {exc}"
        logger.error(msg)
        report.grants_failed += 1
        report.errors.append(msg)


def _sync_schema_grants(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    schema_fqn: str,
    sp_mapping: Dict[str, str],
    report: SyncReport,
) -> None:
    """Sync grants for a single schema."""
    primary_grants = _get_grants(primary_ws, SecurableType.SCHEMA, schema_fqn)
    if not primary_grants:
        return

    mapped = [
        PrivilegeAssignment(
            principal=_map_principal(g.principal, sp_mapping),
            privileges=g.privileges,
        )
        for g in primary_grants
        if g.principal
    ]

    try:
        count = _apply_grants(secondary_ws, SecurableType.SCHEMA, schema_fqn, mapped)
        report.grants_applied += count
        report.objects_processed += 1
    except Exception as exc:
        msg = f"Failed to apply grants for schema '{schema_fqn}': {exc}"
        logger.error(msg)
        report.grants_failed += 1
        report.errors.append(msg)


def _sync_table_grants(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    table_fqn: str,
    sp_mapping: Dict[str, str],
    report: SyncReport,
) -> None:
    """Sync grants for a single table or view."""
    primary_grants = _get_grants(primary_ws, SecurableType.TABLE, table_fqn)
    if not primary_grants:
        return

    mapped = [
        PrivilegeAssignment(
            principal=_map_principal(g.principal, sp_mapping),
            privileges=g.privileges,
        )
        for g in primary_grants
        if g.principal
    ]

    try:
        count = _apply_grants(secondary_ws, SecurableType.TABLE, table_fqn, mapped)
        report.grants_applied += count
        report.objects_processed += 1
    except Exception as exc:
        msg = f"Failed to apply grants for table '{table_fqn}': {exc}"
        logger.warning(msg)  # Warning, not error - table may not be synced yet
        report.grants_failed += 1
        report.errors.append(msg)


def _sync_external_location_grants(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    sp_mapping: Dict[str, str],
    report: SyncReport,
) -> None:
    """Sync grants for all external locations."""
    try:
        locations = list(primary_ws.external_locations.list())
    except Exception as exc:
        logger.error("Failed to list external locations for grants", error=str(exc))
        return

    for loc in locations:
        if not loc.name:
            continue
        primary_grants = _get_grants(
            primary_ws, SecurableType.EXTERNAL_LOCATION, loc.name
        )
        if not primary_grants:
            continue

        mapped = [
            PrivilegeAssignment(
                principal=_map_principal(g.principal, sp_mapping),
                privileges=g.privileges,
            )
            for g in primary_grants
            if g.principal
        ]

        try:
            count = _apply_grants(
                secondary_ws, SecurableType.EXTERNAL_LOCATION, loc.name, mapped
            )
            report.grants_applied += count
            report.objects_processed += 1
        except Exception as exc:
            msg = f"Failed to apply grants for external location '{loc.name}': {exc}"
            logger.error(msg)
            report.grants_failed += 1
            report.errors.append(msg)


def _sync_storage_credential_grants(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    sp_mapping: Dict[str, str],
    report: SyncReport,
) -> None:
    """Sync grants for all storage credentials."""
    try:
        creds = list(primary_ws.storage_credentials.list())
    except Exception as exc:
        logger.error("Failed to list storage credentials for grants", error=str(exc))
        return

    for cred in creds:
        if not cred.name:
            continue
        primary_grants = _get_grants(
            primary_ws, SecurableType.STORAGE_CREDENTIAL, cred.name
        )
        if not primary_grants:
            continue

        mapped = [
            PrivilegeAssignment(
                principal=_map_principal(g.principal, sp_mapping),
                privileges=g.privileges,
            )
            for g in primary_grants
            if g.principal
        ]

        try:
            count = _apply_grants(
                secondary_ws, SecurableType.STORAGE_CREDENTIAL, cred.name, mapped
            )
            report.grants_applied += count
            report.objects_processed += 1
        except Exception as exc:
            msg = f"Failed to apply grants for storage credential '{cred.name}': {exc}"
            logger.error(msg)
            report.grants_failed += 1
            report.errors.append(msg)


def sync_permissions(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    correlation_id: Optional[str] = None,
) -> SyncReport:
    """
    Sync all UC grants from primary to secondary workspace.

    This function MUST be called last in the sync pipeline to ensure all
    objects exist before grants are applied.

    Args:
        primary_ws: Primary workspace client (source).
        secondary_ws: Secondary workspace client (target).
        correlation_id: Optional correlation ID for logging.

    Returns:
        SyncReport with results.
    """
    cid = correlation_id or new_correlation_id()
    report = SyncReport()

    logger.info("Starting permissions sync (must run last)", correlation_id=cid)

    # Build SP ID mapping for cross-workspace principal translation
    sp_mapping = _build_sp_id_mapping(primary_ws, secondary_ws)
    logger.info("Built SP mapping", mapped_count=len(sp_mapping))

    # Sync external location and storage credential grants first
    _sync_external_location_grants(primary_ws, secondary_ws, sp_mapping, report)
    _sync_storage_credential_grants(primary_ws, secondary_ws, sp_mapping, report)

    # Iterate through catalogs, schemas, tables
    try:
        catalogs = [
            c for c in primary_ws.catalogs.list()
            if c.name and c.name not in EXCLUDED_CATALOGS
        ]
    except Exception as exc:
        logger.error("Failed to list catalogs for permission sync", error=str(exc))
        report.grants_failed += 1
        report.errors.append(str(exc))
        return report

    for catalog in catalogs:
        _sync_catalog_grants(
            primary_ws, secondary_ws, catalog.name, sp_mapping, report  # type: ignore[arg-type]
        )

        try:
            schemas = [
                s for s in primary_ws.schemas.list(catalog_name=catalog.name)
                if s.name and s.name not in EXCLUDED_SCHEMAS
            ]
        except Exception as exc:
            logger.warning("Failed to list schemas", catalog=catalog.name, error=str(exc))
            continue

        for schema in schemas:
            schema_fqn = f"{catalog.name}.{schema.name}"
            _sync_schema_grants(
                primary_ws, secondary_ws, schema_fqn, sp_mapping, report
            )

            try:
                tables = list(primary_ws.tables.list(
                    catalog_name=catalog.name,
                    schema_name=schema.name,
                ))
            except Exception as exc:
                logger.warning(
                    "Failed to list tables for permission sync",
                    schema=schema_fqn,
                    error=str(exc),
                )
                continue

            for table in tables:
                table_fqn = f"{catalog.name}.{schema.name}.{table.name}"
                _sync_table_grants(
                    primary_ws, secondary_ws, table_fqn, sp_mapping, report
                )

    logger.info(
        "Permissions sync complete",
        correlation_id=cid,
        **{k: v for k, v in report.to_dict().items() if k != "errors"},
    )
    return report


def run_sync(correlation_id: Optional[str] = None) -> SyncReport:
    """Entry point for permissions sync."""
    from utils.logger import initialize_logging
    initialize_logging()

    cid = correlation_id or new_correlation_id()
    client = DualWorkspaceClient.from_env()

    health = client.health_check()
    if not all(health.values()):
        unhealthy = [k for k, v in health.items() if not v]
        raise RuntimeError(f"Workspace health check failed for: {unhealthy}")

    return sync_permissions(client.primary, client.secondary, cid)


if __name__ == "__main__":
    from utils.logger import initialize_logging
    initialize_logging()

    try:
        report = run_sync()
        print(f"Permission sync complete: {report.to_dict()}")
        sys.exit(0 if report.success else 1)
    except Exception as e:
        logger.error("Permission sync failed", error=str(e), exc_info=True)
        sys.exit(2)
