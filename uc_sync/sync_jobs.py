"""
Sync Databricks Jobs (Workflows) from primary to secondary workspace.

Sync rules:
  CREATE  — exists in primary (by name), missing in secondary → create
  SKIP    — exists in both                                    → do nothing
  DELETE  — exists in secondary, missing in primary           → delete

Critical DR behaviour:
  - All job schedules are created PAUSED in secondary.
    Enabling schedules on secondary while primary is active causes
    duplicate pipeline runs and data duplication.
  - Pool / policy / warehouse / cluster IDs are translated from
    primary IDs to their secondary equivalents using state/compute_id_maps.json
    (written by sync_compute.py).
  - Job permissions (ACLs) are synced after job creation.
"""

from __future__ import annotations

import copy
import os
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import (
    BaseJob,
    CronSchedule,
    PauseStatus,
)
from databricks.sdk.service.iam import AccessControlRequest

from sync_compute import ComputeIdMaps
from utils.logger import get_logger, new_correlation_id
from utils.retry import exponential_backoff_retry

logger = get_logger("sync_jobs")

# Fallback cluster spec used when a job task uses serverless compute and
# the secondary workspace does not have serverless workflows enabled.
# Override with DR_SERVERLESS_FALLBACK_SPARK_VERSION / DR_FALLBACK_NODE_TYPE.
_SERVERLESS_FALLBACK_SPARK_VERSION = os.getenv(
    "DR_SERVERLESS_FALLBACK_SPARK_VERSION", "16.4.x-scala2.12"
)
_FALLBACK_NODE_TYPE = os.getenv("DR_FALLBACK_NODE_TYPE", "Standard_DS3_v2")


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

@dataclass
class SyncReport:
    component: str = "sync_jobs"
    created: int = 0
    deleted: int = 0
    skipped: int = 0
    failed: int = 0
    permissions_synced: int = 0
    errors: List[str] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return self.failed == 0

    def to_dict(self) -> dict:
        return {
            "component": self.component,
            "created": self.created,
            "deleted": self.deleted,
            "skipped": self.skipped,
            "failed": self.failed,
            "permissions_synced": self.permissions_synced,
            "success": self.success,
            "error_count": len(self.errors),
        }


# ---------------------------------------------------------------------------
# ID translation
# ---------------------------------------------------------------------------

def _translate_cluster_spec(spec: Any, id_maps: ComputeIdMaps) -> Any:
    """
    Deep-copy a cluster spec dict/object and translate primary IDs → secondary IDs.
    Works on both SDK objects and raw dicts (from job JSON round-trip).
    """
    if spec is None:
        return None

    # Serialise to dict for uniform handling
    if hasattr(spec, "as_dict"):
        d = spec.as_dict()
    elif isinstance(spec, dict):
        d = copy.deepcopy(spec)
    else:
        return spec

    # Translate instance_pool_id
    pool_id = d.get("instance_pool_id")
    if pool_id and pool_id in id_maps.instance_pools:
        d["instance_pool_id"] = id_maps.instance_pools[pool_id]
        # When pool is set, node_type_id must be absent
        d.pop("node_type_id", None)
        d.pop("enable_elastic_disk", None)

    # Translate policy_id
    policy_id = d.get("policy_id")
    if policy_id and policy_id in id_maps.cluster_policies:
        d["policy_id"] = id_maps.cluster_policies[policy_id]

    return d


def _is_serverless_task(task: Dict[str, Any]) -> bool:
    """Return True if a task has no compute spec — i.e. relies on serverless."""
    return (
        not task.get("existing_cluster_id")
        and not task.get("new_cluster")
        and not task.get("job_cluster_key")
    )


def _serverless_fallback_cluster() -> Dict[str, Any]:
    """Minimal cluster spec used when the secondary workspace lacks serverless workflows."""
    return {
        "spark_version": _SERVERLESS_FALLBACK_SPARK_VERSION,
        "node_type_id": _FALLBACK_NODE_TYPE,
        "num_workers": 1,
    }


def _translate_job_settings(settings_dict: Dict[str, Any], id_maps: ComputeIdMaps) -> Dict[str, Any]:
    """
    Return a copy of a job settings dict with all primary IDs replaced by secondary IDs.
    Also forces all schedule.pause_status = PAUSED and converts serverless tasks to
    use a fallback cluster (for secondary workspaces without serverless workflows).
    """
    d = copy.deepcopy(settings_dict)

    # Pause schedule
    schedule = d.get("schedule")
    if schedule:
        schedule["pause_status"] = "PAUSED"

    # Translate job-level clusters
    for jc in d.get("job_clusters", []):
        if "new_cluster" in jc:
            jc["new_cluster"] = _translate_cluster_spec(jc["new_cluster"], id_maps)

    # Translate task-level resources
    for task in d.get("tasks", []):
        # Serverless task → add fallback cluster so secondary can run it
        if _is_serverless_task(task):
            task["new_cluster"] = _serverless_fallback_cluster()
            logger.debug(
                "Converted serverless task to fallback cluster",
                task_key=task.get("task_key"),
                fallback_node=_FALLBACK_NODE_TYPE,
            )

        # new_cluster inside task
        if "new_cluster" in task:
            task["new_cluster"] = _translate_cluster_spec(task["new_cluster"], id_maps)

        # existing_cluster_id
        cid = task.get("existing_cluster_id")
        if cid and cid in id_maps.clusters:
            task["existing_cluster_id"] = id_maps.clusters[cid]

        # SQL task warehouse_id
        sql_task = task.get("sql_task", {})
        wid = sql_task.get("warehouse_id")
        if wid and wid in id_maps.sql_warehouses:
            sql_task["warehouse_id"] = id_maps.sql_warehouses[wid]

        # dbt task warehouse_id
        dbt_task = task.get("dbt_task", {})
        wid = dbt_task.get("warehouse_id")
        if wid and wid in id_maps.sql_warehouses:
            dbt_task["warehouse_id"] = id_maps.sql_warehouses[wid]

    # Translate continuous mode trigger (if any)
    trigger = d.get("trigger", {})
    if trigger.get("pause_status"):
        trigger["pause_status"] = "PAUSED"

    return d


# ---------------------------------------------------------------------------
# Permissions
# ---------------------------------------------------------------------------

@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _sync_job_permissions(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    primary_job_id: int,
    secondary_job_id: int,
) -> bool:
    """Copy job ACL from primary job to secondary job. Returns True if synced."""
    try:
        acl = primary_ws.permissions.get(
            request_object_type="jobs",
            request_object_id=str(primary_job_id),
        )
        acl_list = acl.access_control_list or []
        if not acl_list:
            return False

        # Filter out system entries (group_name="admins" etc.)
        filtered = [
            a for a in acl_list
            if not (a.group_name and a.group_name.lower() in {"admins"})
        ]
        if not filtered:
            return False

        secondary_ws.permissions.set(
            request_object_type="jobs",
            request_object_id=str(secondary_job_id),
            access_control_list=filtered,
        )
        return True
    except Exception as exc:
        logger.debug(
            "Could not sync job permissions",
            primary_job_id=primary_job_id,
            error=str(exc),
        )
        return False


# ---------------------------------------------------------------------------
# Core sync
# ---------------------------------------------------------------------------

@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _create_job(ws: WorkspaceClient, settings_dict: Dict[str, Any]) -> Any:
    """Create a job from a translated settings dict via the raw REST API.

    ws.jobs.create(**dict) fails when nested values are plain dicts rather than
    typed SDK objects.  Posting the body directly sidesteps that SDK limitation.
    """
    result = ws.api_client.do("POST", "/api/2.1/jobs/create", body=settings_dict)
    # Return a minimal object that exposes .job_id
    class _JobRef:
        def __init__(self, job_id: int):
            self.job_id = job_id
    return _JobRef(result["job_id"])


def sync_jobs(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    correlation_id: Optional[str] = None,
) -> SyncReport:
    """
    Sync all job definitions from primary to secondary.

    Args:
        primary_ws: Source workspace.
        secondary_ws: Target workspace.
        correlation_id: Run correlation ID.

    Returns:
        SyncReport with counts.
    """
    cid = correlation_id or new_correlation_id()
    report = SyncReport()
    id_maps = ComputeIdMaps.load()

    logger.info("Starting jobs sync", correlation_id=cid)

    # Index primary jobs by name
    primary_jobs: Dict[str, BaseJob] = {}
    for job in primary_ws.jobs.list(expand_tasks=True):
        name = job.settings and job.settings.name
        if name:
            primary_jobs[name] = job

    # Index secondary jobs by name
    secondary_jobs: Dict[str, BaseJob] = {}
    for job in secondary_ws.jobs.list(expand_tasks=False):
        name = job.settings and job.settings.name
        if name:
            secondary_jobs[name] = job

    primary_names = set(primary_jobs)
    secondary_names = set(secondary_jobs)

    # Create missing jobs
    for name in primary_names - secondary_names:
        pj = primary_jobs[name]
        try:
            # Serialise settings to plain dict for translation
            settings_raw = pj.settings.as_dict() if pj.settings else {}
            translated = _translate_job_settings(settings_raw, id_maps)

            # Remove read-only / server-managed fields
            for ro_field in ("created_time", "creator_user_name", "run_as"):
                translated.pop(ro_field, None)

            new_job = _create_job(secondary_ws, translated)
            secondary_jobs[name] = new_job
            report.created += 1
            logger.info("Created job", name=name, job_id=new_job.job_id)

            # Sync permissions immediately after creation
            if pj.job_id and new_job.job_id:
                if _sync_job_permissions(primary_ws, secondary_ws, pj.job_id, new_job.job_id):
                    report.permissions_synced += 1

        except Exception as exc:
            msg = f"Failed to create job '{name}': {exc}"
            logger.error(msg)
            report.failed += 1
            report.errors.append(msg)

    # Delete removed jobs
    for name in secondary_names - primary_names:
        sj = secondary_jobs[name]
        try:
            secondary_ws.jobs.delete(job_id=sj.job_id)
            report.deleted += 1
            logger.info("Deleted job", name=name)
        except Exception as exc:
            msg = f"Failed to delete job '{name}': {exc}"
            logger.warning(msg)
            report.errors.append(msg)

    # Sync permissions for already-existing jobs (skip config overwrite)
    for name in primary_names & secondary_names:
        report.skipped += 1
        pj = primary_jobs[name]
        sj = secondary_jobs[name]
        if pj.job_id and sj.job_id:
            if _sync_job_permissions(primary_ws, secondary_ws, pj.job_id, sj.job_id):
                report.permissions_synced += 1

    logger.info(
        "Jobs sync complete",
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

    return sync_jobs(client.primary, client.secondary, correlation_id)


if __name__ == "__main__":
    import sys
    from utils.logger import initialize_logging
    initialize_logging()
    try:
        report = run_sync()
        print(f"Jobs sync complete: {report.to_dict()}")
        sys.exit(0 if report.success else 1)
    except Exception as e:
        logger.error("Jobs sync failed", error=str(e), exc_info=True)
        sys.exit(2)
