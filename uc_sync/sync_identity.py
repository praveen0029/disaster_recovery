"""
Sync Databricks identity resources: Service Principals, Users, Groups (with memberships).

Sync rules (applied per resource type):
  CREATE  — exists in primary, missing in secondary  → create in secondary
  SKIP    — exists in both                           → do nothing (never overwrite)
  DELETE  — exists in secondary, missing in primary  → delete from secondary

Protected principals (never deleted):
  - The two sync service principals (PRIMARY_SP_CLIENT_ID / SECONDARY_SP_CLIENT_ID)
  - The admin user defined by ALERT_EMAIL env var
  - System group names: admins, users, account users
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.iam import (
    ComplexValue,
    Group,
    Patch,
    PatchOp,
    PatchSchema,
    ServicePrincipal,
    User,
)

from utils.logger import get_logger, new_correlation_id
from utils.retry import exponential_backoff_retry

logger = get_logger("sync_identity")

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

SYSTEM_GROUP_NAMES: Set[str] = {"admins", "users", "account users"}

# Attributes to request when listing (reduces payload size)
_USER_ATTRS = "id,userName,displayName,active,emails"
_GROUP_ATTRS = "id,displayName,members"
_SP_ATTRS = "id,applicationId,displayName,active"


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

@dataclass
class SyncReport:
    component: str = "sync_identity"
    users_created: int = 0
    users_deleted: int = 0
    users_skipped: int = 0
    users_failed: int = 0
    groups_created: int = 0
    groups_deleted: int = 0
    groups_skipped: int = 0
    groups_failed: int = 0
    members_added: int = 0
    members_removed: int = 0
    sps_created: int = 0
    sps_deleted: int = 0
    sps_skipped: int = 0
    sps_failed: int = 0
    errors: List[str] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return self.users_failed == 0 and self.groups_failed == 0 and self.sps_failed == 0

    def to_dict(self) -> dict:
        return {
            "component": self.component,
            "users": {
                "created": self.users_created,
                "deleted": self.users_deleted,
                "skipped": self.users_skipped,
                "failed": self.users_failed,
            },
            "groups": {
                "created": self.groups_created,
                "deleted": self.groups_deleted,
                "skipped": self.groups_skipped,
                "failed": self.groups_failed,
                "members_added": self.members_added,
                "members_removed": self.members_removed,
            },
            "service_principals": {
                "created": self.sps_created,
                "deleted": self.sps_deleted,
                "skipped": self.sps_skipped,
                "failed": self.sps_failed,
            },
            "success": self.success,
            "error_count": len(self.errors),
        }


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _protected_sp_app_ids() -> Set[str]:
    """Return Azure application IDs of service principals that must never be deleted."""
    protected: Set[str] = set()
    for var in ("PRIMARY_SP_CLIENT_ID", "SECONDARY_SP_CLIENT_ID"):
        val = os.getenv(var, "").strip()
        if val:
            protected.add(val.lower())
    return protected


def _protected_usernames() -> Set[str]:
    """Return usernames (emails) that must never be deleted from secondary."""
    protected: Set[str] = set()
    admin = os.getenv("ALERT_EMAIL", "").strip().lower()
    if admin:
        protected.add(admin)
    return protected


# ---------------------------------------------------------------------------
# Service principals
# ---------------------------------------------------------------------------

@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _create_sp(ws: WorkspaceClient, sp: ServicePrincipal) -> ServicePrincipal:
    return ws.service_principals.create(
        application_id=sp.application_id,
        display_name=sp.display_name,
        active=sp.active if sp.active is not None else True,
    )


def _sync_service_principals(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    report: SyncReport,
) -> Tuple[Dict[int, int], Dict[int, ServicePrincipal]]:
    """
    Sync service principals primary → secondary.

    Returns:
        (primary_scim_id → secondary_scim_id mapping,
         application_id → secondary SP mapping)
    """
    protected_app_ids = _protected_sp_app_ids()

    # Index by application_id (stable cross-workspace identifier)
    primary_by_app: Dict[int, ServicePrincipal] = {
        sp.application_id: sp
        for sp in primary_ws.service_principals.list(attributes=_SP_ATTRS)
        if sp.application_id is not None
    }
    secondary_by_app: Dict[int, ServicePrincipal] = {
        sp.application_id: sp
        for sp in secondary_ws.service_principals.list(attributes=_SP_ATTRS)
        if sp.application_id is not None
    }

    primary_apps = set(primary_by_app)
    secondary_apps = set(secondary_by_app)

    # Create missing
    for app_id in primary_apps - secondary_apps:
        sp = primary_by_app[app_id]
        try:
            new_sp = _create_sp(secondary_ws, sp)
            secondary_by_app[app_id] = new_sp
            report.sps_created += 1
            logger.info("Created service principal", app_id=app_id, name=sp.display_name)
        except Exception as exc:
            msg = f"Failed to create SP app_id={app_id} ({sp.display_name}): {exc}"
            logger.error(msg)
            report.sps_failed += 1
            report.errors.append(msg)

    # Delete removed (not protected)
    for app_id in secondary_apps - primary_apps:
        sp = secondary_by_app[app_id]
        if str(app_id).lower() in protected_app_ids:
            logger.debug("Skipping deletion of protected SP", app_id=app_id)
            continue
        try:
            secondary_ws.service_principals.delete(id=sp.id)
            del secondary_by_app[app_id]
            report.sps_deleted += 1
            logger.info("Deleted service principal", app_id=app_id, name=sp.display_name)
        except Exception as exc:
            msg = f"Failed to delete SP app_id={app_id}: {exc}"
            logger.warning(msg)
            report.errors.append(msg)

    report.sps_skipped += len(primary_apps & secondary_apps)

    # Build primary SCIM ID → secondary SCIM ID mapping
    scim_id_map: Dict[int, int] = {}
    for app_id, primary_sp in primary_by_app.items():
        sec_sp = secondary_by_app.get(app_id)
        if primary_sp.id and sec_sp and sec_sp.id:
            scim_id_map[primary_sp.id] = sec_sp.id

    return scim_id_map, secondary_by_app


# ---------------------------------------------------------------------------
# Users
# ---------------------------------------------------------------------------

@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _create_user(ws: WorkspaceClient, u: User) -> User:
    return ws.users.create(
        user_name=u.user_name,
        display_name=u.display_name,
        active=u.active if u.active is not None else True,
        emails=u.emails,
    )


def _sync_users(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    report: SyncReport,
) -> Dict[str, int]:
    """
    Sync users by user_name (email).

    Returns:
        username → secondary SCIM ID mapping
    """
    protected_names = _protected_usernames()

    primary_by_name: Dict[str, User] = {
        u.user_name: u
        for u in primary_ws.users.list(attributes=_USER_ATTRS)
        if u.user_name
    }
    secondary_by_name: Dict[str, User] = {
        u.user_name: u
        for u in secondary_ws.users.list(attributes=_USER_ATTRS)
        if u.user_name
    }

    primary_names = set(primary_by_name)
    secondary_names = set(secondary_by_name)

    # Create missing
    for name in primary_names - secondary_names:
        u = primary_by_name[name]
        try:
            new_u = _create_user(secondary_ws, u)
            secondary_by_name[name] = new_u
            report.users_created += 1
            logger.info("Created user", user_name=name)
        except Exception as exc:
            msg = f"Failed to create user {name}: {exc}"
            logger.error(msg)
            report.users_failed += 1
            report.errors.append(msg)

    # Delete removed (not protected)
    for name in secondary_names - primary_names:
        if name.lower() in protected_names:
            logger.debug("Skipping deletion of protected user", user_name=name)
            continue
        u = secondary_by_name[name]
        try:
            secondary_ws.users.delete(id=u.id)
            del secondary_by_name[name]
            report.users_deleted += 1
            logger.info("Deleted user", user_name=name)
        except Exception as exc:
            msg = f"Failed to delete user {name}: {exc}"
            logger.warning(msg)
            report.errors.append(msg)

    report.users_skipped += len(primary_names & secondary_names)

    return {
        name: u.id
        for name, u in secondary_by_name.items()
        if u.id is not None
    }


# ---------------------------------------------------------------------------
# Groups
# ---------------------------------------------------------------------------

@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _create_group(ws: WorkspaceClient, display_name: str) -> Group:
    return ws.groups.create(display_name=display_name)


def _resolve_secondary_member_id(
    member: ComplexValue,
    primary_users_by_id: Dict[int, User],
    primary_sps_by_id: Dict[int, ServicePrincipal],
    secondary_users_by_name: Dict[str, int],
    secondary_sps_by_app: Dict[int, ServicePrincipal],
) -> Optional[int]:
    """Translate a primary member ComplexValue to the secondary SCIM ID."""
    if not member.value:
        return None

    try:
        primary_id = int(member.value)
    except (ValueError, TypeError):
        return None

    ref = (member.ref or "").lower()

    if "serviceprincipal" in ref or "service_principal" in ref:
        sp = primary_sps_by_id.get(primary_id)
        if sp and sp.application_id:
            sec_sp = secondary_sps_by_app.get(sp.application_id)
            return sec_sp.id if sec_sp else None
    else:
        u = primary_users_by_id.get(primary_id)
        if u and u.user_name:
            return secondary_users_by_name.get(u.user_name)

    return None


def _sync_groups(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    report: SyncReport,
) -> None:
    """Sync groups and their memberships."""
    primary_by_name: Dict[str, Group] = {}
    for g in primary_ws.groups.list(attributes=_GROUP_ATTRS):
        if g.display_name and g.display_name.lower() not in SYSTEM_GROUP_NAMES:
            primary_by_name[g.display_name] = g

    secondary_by_name: Dict[str, Group] = {}
    for g in secondary_ws.groups.list(attributes=_GROUP_ATTRS):
        if g.display_name:
            secondary_by_name[g.display_name] = g

    primary_names = set(primary_by_name)
    secondary_names = set(secondary_by_name)

    # Create missing groups
    for name in primary_names - secondary_names:
        try:
            new_g = _create_group(secondary_ws, name)
            secondary_by_name[name] = new_g
            report.groups_created += 1
            logger.info("Created group", name=name)
        except Exception as exc:
            msg = f"Failed to create group '{name}': {exc}"
            logger.error(msg)
            report.groups_failed += 1
            report.errors.append(msg)

    # Delete removed (not system groups)
    for name in secondary_names - primary_names:
        if name.lower() in SYSTEM_GROUP_NAMES:
            continue
        try:
            secondary_ws.groups.delete(id=secondary_by_name[name].id)
            del secondary_by_name[name]
            report.groups_deleted += 1
            logger.info("Deleted group", name=name)
        except Exception as exc:
            msg = f"Failed to delete group '{name}': {exc}"
            logger.warning(msg)
            report.errors.append(msg)

    # Skip groups that exist in both (no config overwrite)
    report.groups_skipped += len(primary_names & secondary_names)

    # Sync memberships for all groups that exist in both workspaces
    # Build lookup indexes for member ID resolution
    primary_users_by_id: Dict[int, User] = {
        u.id: u
        for u in primary_ws.users.list(attributes="id,userName")
        if u.id is not None
    }
    primary_sps_by_id: Dict[int, ServicePrincipal] = {
        sp.id: sp
        for sp in primary_ws.service_principals.list(attributes="id,applicationId")
        if sp.id is not None
    }
    secondary_users_by_name: Dict[str, int] = {
        u.user_name: u.id
        for u in secondary_ws.users.list(attributes="id,userName")
        if u.user_name and u.id is not None
    }
    secondary_sps_by_app: Dict[int, ServicePrincipal] = {
        sp.application_id: sp
        for sp in secondary_ws.service_principals.list(attributes="id,applicationId")
        if sp.application_id is not None
    }

    for name in primary_names & set(secondary_by_name):
        pg = primary_by_name[name]
        sg = secondary_by_name[name]

        # Desired secondary member IDs
        desired: Set[int] = set()
        for m in (pg.members or []):
            sec_id = _resolve_secondary_member_id(
                m,
                primary_users_by_id,
                primary_sps_by_id,
                secondary_users_by_name,
                secondary_sps_by_app,
            )
            if sec_id is not None:
                desired.add(sec_id)

        # Current secondary member IDs (fetch full group object for members)
        try:
            sg_full = secondary_ws.groups.get(id=sg.id)
            current: Set[int] = {
                int(m.value)
                for m in (sg_full.members or [])
                if m.value
            }
        except Exception:
            current = set()

        to_add = desired - current
        to_remove = current - desired

        if not to_add and not to_remove:
            continue

        operations: List[Patch] = []
        if to_add:
            operations.append(Patch(
                op=PatchOp.ADD,
                path="members",
                value=[{"value": str(mid)} for mid in to_add],
            ))
        for mid in to_remove:
            operations.append(Patch(
                op=PatchOp.REMOVE,
                path=f'members[value eq "{mid}"]',
            ))

        try:
            secondary_ws.groups.patch(
                id=sg.id,
                operations=operations,
                schemas=[PatchSchema.URN_IETF_PARAMS_SCIM_API_MESSAGES_2_0_PATCH_OP],
            )
            report.members_added += len(to_add)
            report.members_removed += len(to_remove)
            logger.info(
                "Updated group membership",
                group=name,
                added=len(to_add),
                removed=len(to_remove),
            )
        except Exception as exc:
            msg = f"Failed to update membership for group '{name}': {exc}"
            logger.error(msg)
            report.errors.append(msg)


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------

def sync_identity(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    correlation_id: Optional[str] = None,
) -> SyncReport:
    """
    Sync all identity resources from primary to secondary.

    Execution order:
      1. Service principals (groups may reference them)
      2. Users
      3. Groups + memberships (depend on users and SPs existing in secondary)

    Args:
        primary_ws: Source workspace client.
        secondary_ws: Target workspace client.
        correlation_id: Optional run-level correlation ID.

    Returns:
        SyncReport with per-resource-type counts.
    """
    cid = correlation_id or new_correlation_id()
    report = SyncReport()
    logger.info("Starting identity sync", correlation_id=cid)

    logger.info("Syncing service principals")
    _sync_service_principals(primary_ws, secondary_ws, report)

    logger.info("Syncing users")
    _sync_users(primary_ws, secondary_ws, report)

    logger.info("Syncing groups and memberships")
    _sync_groups(primary_ws, secondary_ws, report)

    logger.info(
        "Identity sync complete",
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

    return sync_identity(client.primary, client.secondary, correlation_id)


if __name__ == "__main__":
    import sys
    from utils.logger import initialize_logging
    initialize_logging()
    try:
        report = run_sync()
        print(f"Identity sync complete: {report.to_dict()}")
        sys.exit(0 if report.success else 1)
    except Exception as e:
        logger.error("Identity sync failed", error=str(e), exc_info=True)
        sys.exit(2)
