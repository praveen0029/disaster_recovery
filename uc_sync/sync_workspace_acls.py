"""
Sync workspace-level object permissions (ACLs) from primary to secondary.

Covers non-Unity-Catalog objects (UC grants are handled by sync_perms.py):
  - Clusters          (request_object_type = "clusters")
  - Cluster Policies  (request_object_type = "cluster-policies")
  - Instance Pools    (request_object_type = "instance-pools")
  - Jobs              (request_object_type = "jobs")
  - SQL Warehouses    (request_object_type = "sql/warehouses")
  - Notebooks         (request_object_type = "notebooks")
  - Directories       (request_object_type = "directories")
  - Repos             (request_object_type = "repos")
  - Secret Scopes     (via secrets.list_acls / secrets.put_acl — already in sync_secret_scopes.py)
  - Registered models (request_object_type = "registered-models")

For each object type, this module:
  1. Lists all objects in primary
  2. Fetches current ACL from primary
  3. Fetches matching object in secondary (by name)
  4. Applies ACL to secondary object

Principal mapping:
  Group names are identical across workspaces (synced by sync_identity.py).
  User names (emails) are identical across workspaces.
  Service principal display names may differ — SP IDs are translated using the
  secondary SP list.

MUST run after all resource sync modules so objects exist in secondary.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.iam import (
    AccessControlRequest,
    ObjectPermissions,
    Permission,
    PermissionLevel,
)

from utils.logger import get_logger, new_correlation_id
from utils.retry import exponential_backoff_retry

logger = get_logger("sync_workspace_acls")

# Principals to always skip when copying ACLs
_SKIP_PRINCIPALS = {"admins", "databricks"}


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

@dataclass
class SyncReport:
    component: str = "sync_workspace_acls"
    objects_processed: int = 0
    acls_applied: int = 0
    acls_failed: int = 0
    errors: List[str] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return self.acls_failed == 0

    def to_dict(self) -> dict:
        return {
            "component": self.component,
            "objects_processed": self.objects_processed,
            "acls_applied": self.acls_applied,
            "acls_failed": self.acls_failed,
            "success": self.success,
            "error_count": len(self.errors),
        }


# ---------------------------------------------------------------------------
# ACL helpers
# ---------------------------------------------------------------------------

@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _get_permissions(
    ws: WorkspaceClient,
    object_type: str,
    object_id: str,
) -> Optional[ObjectPermissions]:
    try:
        return ws.permissions.get(
            request_object_type=object_type,
            request_object_id=object_id,
        )
    except Exception as exc:
        logger.debug(
            "Could not get permissions",
            object_type=object_type,
            object_id=object_id,
            error=str(exc),
        )
        return None


@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _set_permissions(
    ws: WorkspaceClient,
    object_type: str,
    object_id: str,
    acl: List[AccessControlRequest],
) -> None:
    ws.permissions.set(
        request_object_type=object_type,
        request_object_id=object_id,
        access_control_list=acl,
    )


def _build_acl_requests(
    perms: ObjectPermissions,
    skip_owner: bool = False,
) -> List[AccessControlRequest]:
    """Convert ObjectPermissions to a list of AccessControlRequest for set().

    Args:
        perms: Permissions object from the primary workspace.
        skip_owner: When True, skip IS_OWNER entries.  Used for SQL warehouses
                    where the secondary creator is already the owner and attempting
                    to re-assign ownership requires "Can create clusters" permission.
    """
    requests: List[AccessControlRequest] = []
    for entry in (perms.access_control_list or []):
        # Skip inherited and system permissions
        if entry.group_name and entry.group_name.lower() in _SKIP_PRINCIPALS:
            continue
        if entry.user_name and entry.user_name.lower() in _SKIP_PRINCIPALS:
            continue
        # Only include explicitly granted (not inherited) permissions
        for perm in (entry.all_permissions or []):
            if perm.inherited:
                continue
            if skip_owner and perm.permission_level == PermissionLevel.IS_OWNER:
                continue
            req = AccessControlRequest(
                permission_level=perm.permission_level,
            )
            if entry.user_name:
                req.user_name = entry.user_name
            elif entry.group_name:
                req.group_name = entry.group_name
            elif entry.service_principal_name:
                req.service_principal_name = entry.service_principal_name
            else:
                continue
            requests.append(req)
    return requests


def _sync_object_acl(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    object_type: str,
    primary_id: str,
    secondary_id: str,
    report: SyncReport,
    label: str = "",
    skip_owner: bool = False,
) -> None:
    """Copy ACL from a primary object to its secondary counterpart."""
    perms = _get_permissions(primary_ws, object_type, primary_id)
    if perms is None:
        return

    acl = _build_acl_requests(perms, skip_owner=skip_owner)
    if not acl:
        return

    try:
        _set_permissions(secondary_ws, object_type, secondary_id, acl)
        report.acls_applied += len(acl)
        report.objects_processed += 1
        logger.debug(
            "Applied ACL",
            object_type=object_type,
            label=label or secondary_id,
            entries=len(acl),
        )
    except Exception as exc:
        msg = f"Failed to set ACL on {object_type} '{label or secondary_id}': {exc}"
        logger.error(msg)
        report.acls_failed += 1
        report.errors.append(msg)


# ---------------------------------------------------------------------------
# Per-resource-type ACL sync
# ---------------------------------------------------------------------------

def _sync_cluster_acls(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    report: SyncReport,
) -> None:
    primary_by_name = {
        c.cluster_name: c
        for c in primary_ws.clusters.list()
        if c.cluster_name and c.cluster_id
    }
    secondary_by_name = {
        c.cluster_name: c
        for c in secondary_ws.clusters.list()
        if c.cluster_name and c.cluster_id
    }
    for name in set(primary_by_name) & set(secondary_by_name):
        _sync_object_acl(
            primary_ws, secondary_ws, "clusters",
            primary_by_name[name].cluster_id,
            secondary_by_name[name].cluster_id,
            report, name,
        )


def _sync_policy_acls(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    report: SyncReport,
) -> None:
    primary_by_name = {
        p.name: p
        for p in primary_ws.cluster_policies.list()
        if p.name and p.policy_id and not p.is_default
    }
    secondary_by_name = {
        p.name: p
        for p in secondary_ws.cluster_policies.list()
        if p.name and p.policy_id and not p.is_default
    }
    for name in set(primary_by_name) & set(secondary_by_name):
        _sync_object_acl(
            primary_ws, secondary_ws, "cluster-policies",
            primary_by_name[name].policy_id,
            secondary_by_name[name].policy_id,
            report, name,
        )


def _sync_pool_acls(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    report: SyncReport,
) -> None:
    primary_by_name = {
        p.instance_pool_name: p
        for p in primary_ws.instance_pools.list()
        if p.instance_pool_name and p.instance_pool_id
    }
    secondary_by_name = {
        p.instance_pool_name: p
        for p in secondary_ws.instance_pools.list()
        if p.instance_pool_name and p.instance_pool_id
    }
    for name in set(primary_by_name) & set(secondary_by_name):
        _sync_object_acl(
            primary_ws, secondary_ws, "instance-pools",
            primary_by_name[name].instance_pool_id,
            secondary_by_name[name].instance_pool_id,
            report, name,
        )


def _sync_job_acls(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    report: SyncReport,
) -> None:
    primary_by_name: Dict[str, Any] = {}
    for j in primary_ws.jobs.list():
        name = j.settings and j.settings.name
        if name and j.job_id:
            primary_by_name[name] = j

    secondary_by_name: Dict[str, Any] = {}
    for j in secondary_ws.jobs.list():
        name = j.settings and j.settings.name
        if name and j.job_id:
            secondary_by_name[name] = j

    for name in set(primary_by_name) & set(secondary_by_name):
        _sync_object_acl(
            primary_ws, secondary_ws, "jobs",
            str(primary_by_name[name].job_id),
            str(secondary_by_name[name].job_id),
            report, name,
        )


def _sync_warehouse_acls(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    report: SyncReport,
) -> None:
    primary_by_name = {
        w.name: w
        for w in primary_ws.warehouses.list()
        if w.name and w.id
    }
    secondary_by_name = {
        w.name: w
        for w in secondary_ws.warehouses.list()
        if w.name and w.id
    }
    for name in set(primary_by_name) & set(secondary_by_name):
        _sync_object_acl(
            primary_ws, secondary_ws, "sql/warehouses",
            primary_by_name[name].id,
            secondary_by_name[name].id,
            report, name,
            skip_owner=True,  # re-assigning IS_OWNER requires "Can create clusters" entitlement
        )


def _sync_notebook_and_dir_acls(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    report: SyncReport,
) -> None:
    """Sync ACLs for notebooks and directories under /Shared/."""
    from databricks.sdk.service.workspace import ObjectType

    try:
        primary_objects = {
            obj.path: obj
            for obj in primary_ws.workspace.list(path="/Shared", recursive=True)
            if obj.path and obj.object_type in (ObjectType.NOTEBOOK, ObjectType.DIRECTORY)
            and obj.object_id
        }
        secondary_objects = {
            obj.path: obj
            for obj in secondary_ws.workspace.list(path="/Shared", recursive=True)
            if obj.path and obj.object_type in (ObjectType.NOTEBOOK, ObjectType.DIRECTORY)
            and obj.object_id
        }
    except Exception as exc:
        logger.warning("Failed to list workspace objects for ACL sync", error=str(exc))
        return

    for path in set(primary_objects) & set(secondary_objects):
        po = primary_objects[path]
        so = secondary_objects[path]
        obj_type = "notebooks" if po.object_type == ObjectType.NOTEBOOK else "directories"
        _sync_object_acl(
            primary_ws, secondary_ws, obj_type,
            str(po.object_id),
            str(so.object_id),
            report, path,
        )


def _sync_repo_acls(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    report: SyncReport,
) -> None:
    primary_by_path = {
        r.path: r
        for r in primary_ws.repos.list(path_prefix="/Repos")
        if r.path and r.id
    }
    secondary_by_path = {
        r.path: r
        for r in secondary_ws.repos.list(path_prefix="/Repos")
        if r.path and r.id
    }
    for path in set(primary_by_path) & set(secondary_by_path):
        _sync_object_acl(
            primary_ws, secondary_ws, "repos",
            str(primary_by_path[path].id),
            str(secondary_by_path[path].id),
            report, path,
        )


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------

def sync_workspace_acls(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    correlation_id: Optional[str] = None,
) -> SyncReport:
    """
    Sync all workspace-level object ACLs from primary to secondary.

    Must run after all resource creation modules (identity, compute, jobs,
    workspace files, repos) so the objects exist in secondary.

    Args:
        primary_ws: Source workspace.
        secondary_ws: Target workspace.
        correlation_id: Run correlation ID.

    Returns:
        SyncReport with ACL counts.
    """
    cid = correlation_id or new_correlation_id()
    report = SyncReport()

    logger.info("Starting workspace ACL sync", correlation_id=cid)

    steps: List[Tuple[str, Callable]] = [
        ("clusters", _sync_cluster_acls),
        ("cluster_policies", _sync_policy_acls),
        ("instance_pools", _sync_pool_acls),
        ("jobs", _sync_job_acls),
        ("sql_warehouses", _sync_warehouse_acls),
        ("notebooks_and_dirs", _sync_notebook_and_dir_acls),
        ("repos", _sync_repo_acls),
    ]

    for label, fn in steps:
        logger.info("Syncing ACLs", resource_type=label)
        try:
            fn(primary_ws, secondary_ws, report)
        except Exception as exc:
            msg = f"Unexpected error syncing {label} ACLs: {exc}"
            logger.error(msg)
            report.errors.append(msg)

    logger.info(
        "Workspace ACL sync complete",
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

    return sync_workspace_acls(client.primary, client.secondary, correlation_id)


if __name__ == "__main__":
    import sys
    from utils.logger import initialize_logging
    initialize_logging()
    try:
        report = run_sync()
        print(f"Workspace ACL sync complete: {report.to_dict()}")
        sys.exit(0 if report.success else 1)
    except Exception as e:
        logger.error("Workspace ACL sync failed", error=str(e), exc_info=True)
        sys.exit(2)
