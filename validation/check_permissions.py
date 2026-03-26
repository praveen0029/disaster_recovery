"""
Permissions verification for DR secondary workspace.

Compares actual UC grants against a permissions baseline file
(config/permissions_baseline.json) and reports discrepancies.
"""

from __future__ import annotations

import json
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import SecurableType

from uc_sync.utils.logger import get_logger, initialize_logging
from uc_sync.utils.workspace_client import DualWorkspaceClient

logger = get_logger("check_permissions")

BASELINE_FILE = Path(__file__).parent.parent / "config" / "permissions_baseline.json"


@dataclass
class PermissionDiscrepancy:
    object_type: str
    object_name: str
    principal: str
    expected_privileges: List[str]
    actual_privileges: List[str]
    discrepancy_type: str  # 'missing' | 'extra' | 'mismatch'


@dataclass
class PermissionsReport:
    compliant: bool = True
    total_objects_checked: int = 0
    discrepancies: List[PermissionDiscrepancy] = field(default_factory=list)
    missing_grants: int = 0
    extra_grants: int = 0
    error: Optional[str] = None

    @property
    def success(self) -> bool:
        return self.error is None

    def to_dict(self) -> dict:
        return {
            "compliant": self.compliant,
            "total_objects_checked": self.total_objects_checked,
            "missing_grants": self.missing_grants,
            "extra_grants": self.extra_grants,
            "discrepancy_count": len(self.discrepancies),
            "discrepancies": [
                {
                    "object_type": d.object_type,
                    "object_name": d.object_name,
                    "principal": d.principal,
                    "expected": d.expected_privileges,
                    "actual": d.actual_privileges,
                    "type": d.discrepancy_type,
                }
                for d in self.discrepancies[:50]  # Limit output
            ],
            "success": self.success,
            "error": self.error,
        }


def _load_baseline() -> dict:
    """
    Load permissions baseline from config/permissions_baseline.json.

    If the baseline file doesn't exist, returns an empty baseline
    and logs a warning.

    Returns:
        Baseline dict with structure:
        {
          "catalogs": {"catalog_name": {"principal": ["PRIVILEGE"]}},
          "schemas": {"catalog.schema": {"principal": ["PRIVILEGE"]}},
          "sql_warehouses": {"warehouse_name": {"principal": "permission_level"}},
          "cluster_policies": {"policy_name": {"principal": "permission_level"}}
        }
    """
    if not BASELINE_FILE.exists():
        logger.warning(
            "Permissions baseline file not found, creating empty baseline",
            path=str(BASELINE_FILE),
        )
        BASELINE_FILE.parent.mkdir(parents=True, exist_ok=True)
        empty_baseline = {
            "catalogs": {},
            "schemas": {},
            "tables": {},
            "external_locations": {},
            "storage_credentials": {},
            "sql_warehouses": {},
            "cluster_policies": {},
        }
        with open(BASELINE_FILE, "w") as f:
            json.dump(empty_baseline, f, indent=2)
        return empty_baseline

    with open(BASELINE_FILE) as f:
        return json.load(f)


def _get_actual_grants(
    ws: WorkspaceClient,
    securable_type: SecurableType,
    full_name: str,
) -> Dict[str, Set[str]]:
    """
    Get actual grants for an object in the workspace.

    Returns:
        Dict mapping principal -> set of privileges.
    """
    try:
        result = ws.grants.get(securable_type=securable_type, full_name=full_name)
        assignments = result.privilege_assignments or []
        return {
            a.principal: set(p.value for p in (a.privileges or []) if p)
            for a in assignments
            if a.principal
        }
    except Exception as exc:
        logger.debug(
            "Could not get grants",
            object=full_name,
            error=str(exc),
        )
        return {}


def _compare_grants(
    object_type: str,
    object_name: str,
    expected: Dict[str, List[str]],
    actual: Dict[str, Set[str]],
    report: PermissionsReport,
) -> None:
    """
    Compare expected vs actual grants and record discrepancies.

    Args:
        object_type: Type of object (catalog, schema, etc.)
        object_name: Object name/identifier.
        expected: Expected grants {principal: [privilege, ...]}.
        actual: Actual grants {principal: {privilege, ...}}.
        report: Report to append discrepancies to.
    """
    report.total_objects_checked += 1

    all_principals = set(expected.keys()) | set(actual.keys())

    for principal in all_principals:
        expected_privs = set(expected.get(principal, []))
        actual_privs = actual.get(principal, set())

        if expected_privs == actual_privs:
            continue

        missing_privs = expected_privs - actual_privs
        extra_privs = actual_privs - expected_privs

        if missing_privs:
            disc = PermissionDiscrepancy(
                object_type=object_type,
                object_name=object_name,
                principal=principal,
                expected_privileges=list(expected_privs),
                actual_privileges=list(actual_privs),
                discrepancy_type="missing",
            )
            report.discrepancies.append(disc)
            report.missing_grants += len(missing_privs)
            report.compliant = False
            logger.warning(
                "Missing grants",
                object=f"{object_type}:{object_name}",
                principal=principal,
                missing=list(missing_privs),
            )

        if extra_privs:
            disc = PermissionDiscrepancy(
                object_type=object_type,
                object_name=object_name,
                principal=principal,
                expected_privileges=list(expected_privs),
                actual_privileges=list(actual_privs),
                discrepancy_type="extra",
            )
            report.discrepancies.append(disc)
            report.extra_grants += len(extra_privs)
            # Extra grants are informational warnings, not compliance failures
            logger.debug(
                "Extra grants (not in baseline)",
                object=f"{object_type}:{object_name}",
                principal=principal,
                extra=list(extra_privs),
            )


def check_permissions(
    secondary_ws: Optional[WorkspaceClient] = None,
    baseline_path: Optional[Path] = None,
) -> PermissionsReport:
    """
    Verify permissions in secondary workspace against baseline.

    Args:
        secondary_ws: Secondary workspace client (created from env if not provided).
        baseline_path: Path to permissions baseline JSON file.

    Returns:
        PermissionsReport with compliance results.
    """
    report = PermissionsReport()

    # Load baseline
    baseline_file = baseline_path or BASELINE_FILE
    try:
        if baseline_file.exists():
            with open(baseline_file) as f:
                baseline = json.load(f)
        else:
            baseline = _load_baseline()
    except Exception as exc:
        report.error = f"Failed to load permissions baseline: {exc}"
        logger.error(report.error)
        return report

    # Connect to secondary workspace
    if secondary_ws is None:
        try:
            client = DualWorkspaceClient.from_env()
            secondary_ws = client.secondary
        except Exception as exc:
            report.error = f"Failed to connect to secondary workspace: {exc}"
            logger.error(report.error)
            return report

    logger.info("Starting permissions check against baseline")

    # Check catalog grants
    for catalog_name, expected_grants in baseline.get("catalogs", {}).items():
        actual = _get_actual_grants(secondary_ws, SecurableType.CATALOG, catalog_name)
        _compare_grants("catalog", catalog_name, expected_grants, actual, report)

    # Check schema grants
    for schema_fqn, expected_grants in baseline.get("schemas", {}).items():
        actual = _get_actual_grants(secondary_ws, SecurableType.SCHEMA, schema_fqn)
        _compare_grants("schema", schema_fqn, expected_grants, actual, report)

    # Check table grants (sample - checking all tables would be too slow)
    for table_fqn, expected_grants in baseline.get("tables", {}).items():
        actual = _get_actual_grants(secondary_ws, SecurableType.TABLE, table_fqn)
        _compare_grants("table", table_fqn, expected_grants, actual, report)

    # Check external location grants
    for loc_name, expected_grants in baseline.get("external_locations", {}).items():
        actual = _get_actual_grants(
            secondary_ws, SecurableType.EXTERNAL_LOCATION, loc_name
        )
        _compare_grants("external_location", loc_name, expected_grants, actual, report)

    # Check storage credential grants
    for cred_name, expected_grants in baseline.get("storage_credentials", {}).items():
        actual = _get_actual_grants(
            secondary_ws, SecurableType.STORAGE_CREDENTIAL, cred_name
        )
        _compare_grants("storage_credential", cred_name, expected_grants, actual, report)

    # Check SQL warehouse permissions
    for warehouse_name, expected_permissions in baseline.get("sql_warehouses", {}).items():
        try:
            warehouses = list(secondary_ws.warehouses.list())
            wh = next((w for w in warehouses if w.name == warehouse_name), None)
            if wh:
                perms = secondary_ws.permissions.get("warehouses", wh.id)
                actual_acls = {
                    acl.user_name or acl.group_name or acl.service_principal_name: {
                        acl.all_permissions[0].permission_level.value
                        if acl.all_permissions else ""
                    }
                    for acl in (perms.access_control_list or [])
                    if acl.all_permissions
                }
                report.total_objects_checked += 1
                # Compare warehouse permissions
                for principal, expected_level in expected_permissions.items():
                    actual_levels = actual_acls.get(principal, set())
                    if expected_level not in actual_levels:
                        report.missing_grants += 1
                        report.compliant = False
                        report.discrepancies.append(PermissionDiscrepancy(
                            object_type="sql_warehouse",
                            object_name=warehouse_name,
                            principal=principal,
                            expected_privileges=[expected_level],
                            actual_privileges=list(actual_levels),
                            discrepancy_type="missing",
                        ))
        except Exception as exc:
            logger.warning(
                "Could not check warehouse permissions",
                warehouse=warehouse_name,
                error=str(exc),
            )

    status = "COMPLIANT" if report.compliant else "NON_COMPLIANT"
    logger.info(
        "Permissions check complete",
        status=status,
        objects_checked=report.total_objects_checked,
        discrepancies=len(report.discrepancies),
    )

    return report


if __name__ == "__main__":
    initialize_logging()

    report = check_permissions()
    print(json.dumps(report.to_dict(), indent=2))

    if not report.compliant:
        print(f"\nPERMISSIONS NON-COMPLIANT: {len(report.discrepancies)} discrepancies found")
        sys.exit(1)
    else:
        print("\nPermissions check: COMPLIANT")
        sys.exit(0)
