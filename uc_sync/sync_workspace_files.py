"""
Sync workspace files (notebooks, files, directories) and MLflow experiments
from primary to secondary workspace.

Workspace files scope:
  Syncs /Shared/ directory recursively. Per-user /Users/{email}/ directories
  and /Repos/ are excluded (Repos handled by sync_repos.py).
  Configurable via WORKSPACE_SYNC_ROOTS env var (comma-separated paths).

Object types synced:
  - NOTEBOOK   (exported as SOURCE format to preserve language)
  - FILE       (raw binary/text files)
  - DIRECTORY  (recreated in secondary)

Lakeview dashboards (.lvdash.json) are handled by sync_dashboards.py and
are excluded here to avoid double-processing.

MLflow experiments:
  Experiment definitions (name, artifact_location, tags) are synced.
  Artifact files and run data are NOT synced (ADLS geo-replication handles that).
  Artifact location is remapped from primary ADLS to secondary ADLS using
  PRIMARY_ADLS_ACCOUNT / SECONDARY_ADLS_ACCOUNT env vars.

Sync rules:
  CREATE  — path/name in primary, missing in secondary → create
  SKIP    — exists in both                             → do nothing
  DELETE  — in secondary, not in primary               → delete
"""

from __future__ import annotations

import base64
import os
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.workspace import (
    ExportFormat,
    ImportFormat,
    ObjectType,
    ObjectInfo,
)

from utils.logger import get_logger, new_correlation_id
from utils.retry import exponential_backoff_retry

logger = get_logger("sync_workspace_files")

_LVDASH_SUFFIX = ".lvdash.json"
_DEFAULT_SYNC_ROOTS = ["/Shared"]

_EXCLUDED_ROOTS = {"/Repos", "/Users"}


def _sync_roots() -> List[str]:
    raw = os.getenv("WORKSPACE_SYNC_ROOTS", "")
    if raw.strip():
        return [r.strip() for r in raw.split(",") if r.strip()]
    return _DEFAULT_SYNC_ROOTS


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

@dataclass
class SyncReport:
    component: str = "sync_workspace_files"
    files_created: int = 0
    files_deleted: int = 0
    files_skipped: int = 0
    files_failed: int = 0
    experiments_created: int = 0
    experiments_deleted: int = 0
    experiments_skipped: int = 0
    experiments_failed: int = 0
    errors: List[str] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return self.files_failed == 0 and self.experiments_failed == 0

    def to_dict(self) -> dict:
        return {
            "component": self.component,
            "workspace_files": {
                "created": self.files_created,
                "deleted": self.files_deleted,
                "skipped": self.files_skipped,
                "failed": self.files_failed,
            },
            "mlflow_experiments": {
                "created": self.experiments_created,
                "deleted": self.experiments_deleted,
                "skipped": self.experiments_skipped,
                "failed": self.experiments_failed,
            },
            "success": self.success,
            "error_count": len(self.errors),
        }


# ---------------------------------------------------------------------------
# Workspace files helpers
# ---------------------------------------------------------------------------

def _list_objects(ws: WorkspaceClient, path: str) -> List[ObjectInfo]:
    """Recursively list all objects under a workspace path."""
    try:
        return list(ws.workspace.list(path=path, recursive=True))
    except Exception as exc:
        logger.warning("Failed to list workspace path", path=path, error=str(exc))
        return []


def _should_sync(obj: ObjectInfo) -> bool:
    """Return True if this object should be synced."""
    path = obj.path or ""
    # Skip Lakeview dashboards (handled by sync_dashboards.py)
    if path.endswith(_LVDASH_SUFFIX):
        return False
    # Skip excluded roots
    for root in _EXCLUDED_ROOTS:
        if path.startswith(root):
            return False
    return obj.object_type in (ObjectType.NOTEBOOK, ObjectType.FILE, ObjectType.DIRECTORY)


@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _export_object(ws: WorkspaceClient, path: str, obj_type: ObjectType) -> Optional[bytes]:
    """Export a workspace object as bytes."""
    try:
        fmt = ExportFormat.SOURCE if obj_type == ObjectType.NOTEBOOK else ExportFormat.AUTO
        result = ws.workspace.export(path=path, format=fmt)
        content = result.content
        if not content:
            return None
        if isinstance(content, str):
            return base64.b64decode(content)
        return content
    except Exception as exc:
        logger.warning("Failed to export workspace object", path=path, error=str(exc))
        return None


@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _ensure_dir(ws: WorkspaceClient, path: str) -> None:
    try:
        ws.workspace.mkdirs(path=path)
    except Exception:
        pass


@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _import_object(
    ws: WorkspaceClient,
    path: str,
    content: bytes,
    obj_type: ObjectType,
    language: Optional[str],
) -> None:
    parent = path.rsplit("/", 1)[0]
    _ensure_dir(ws, parent)

    fmt = ImportFormat.SOURCE if obj_type == ObjectType.NOTEBOOK else ImportFormat.AUTO
    kwargs = dict(
        path=path,
        content=base64.b64encode(content).decode("utf-8"),
        format=fmt,
        overwrite=False,
    )
    if language:
        kwargs["language"] = language

    ws.workspace.import_(**kwargs)


def _sync_workspace_files(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    report: SyncReport,
) -> None:
    roots = _sync_roots()

    for root in roots:
        primary_objects: Dict[str, ObjectInfo] = {
            obj.path: obj
            for obj in _list_objects(primary_ws, root)
            if obj.path and _should_sync(obj)
        }
        secondary_objects: Dict[str, ObjectInfo] = {
            obj.path: obj
            for obj in _list_objects(secondary_ws, root)
            if obj.path and _should_sync(obj)
        }

        primary_paths = set(primary_objects)
        secondary_paths = set(secondary_objects)

        # Create missing
        for path in primary_paths - secondary_paths:
            obj = primary_objects[path]
            if obj.object_type == ObjectType.DIRECTORY:
                try:
                    _ensure_dir(secondary_ws, path)
                    report.files_created += 1
                except Exception as exc:
                    msg = f"Failed to create directory '{path}': {exc}"
                    logger.error(msg)
                    report.files_failed += 1
                    report.errors.append(msg)
                continue

            content = _export_object(primary_ws, path, obj.object_type)
            if content is None:
                msg = f"Could not export workspace object '{path}'"
                logger.warning(msg)
                report.files_failed += 1
                report.errors.append(msg)
                continue

            try:
                lang = str(obj.language) if obj.language else None
                _import_object(secondary_ws, path, content, obj.object_type, lang)
                report.files_created += 1
                logger.info("Created workspace object", path=path, type=str(obj.object_type))
            except Exception as exc:
                msg = f"Failed to import workspace object '{path}': {exc}"
                logger.error(msg)
                report.files_failed += 1
                report.errors.append(msg)

        # Delete removed
        for path in secondary_paths - primary_paths:
            obj = secondary_objects[path]
            try:
                is_dir = obj.object_type == ObjectType.DIRECTORY
                secondary_ws.workspace.delete(path=path, recursive=is_dir)
                report.files_deleted += 1
                logger.info("Deleted workspace object", path=path)
            except Exception as exc:
                msg = f"Failed to delete workspace object '{path}': {exc}"
                logger.warning(msg)
                report.errors.append(msg)

        report.files_skipped += len(primary_paths & secondary_paths)


# ---------------------------------------------------------------------------
# MLflow experiments
# ---------------------------------------------------------------------------

def _remap_artifact_location(location: Optional[str]) -> Optional[str]:
    """Replace primary ADLS account name with secondary in artifact location."""
    if not location:
        return location
    primary_acct = os.getenv("PRIMARY_ADLS_ACCOUNT", "adlscilake01")
    secondary_acct = os.getenv("SECONDARY_ADLS_ACCOUNT", "adlssilake01")
    if primary_acct and secondary_acct and primary_acct in location:
        return location.replace(primary_acct, secondary_acct)
    return location


def _sync_mlflow_experiments(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    report: SyncReport,
) -> None:
    """Sync MLflow experiment definitions (metadata only, not run data)."""
    # List experiments — exclude auto-created Databricks system experiments
    try:
        primary_experiments = {
            e.name: e
            for e in primary_ws.experiments.list_experiments()
            if e.name and not e.name.startswith("/Users/") and e.lifecycle_stage == "active"
        }
    except Exception as exc:
        logger.warning("Failed to list primary MLflow experiments", error=str(exc))
        return

    try:
        secondary_experiments = {
            e.name: e
            for e in secondary_ws.experiments.list_experiments()
            if e.name and e.lifecycle_stage == "active"
        }
    except Exception as exc:
        logger.warning("Failed to list secondary MLflow experiments", error=str(exc))
        secondary_experiments = {}

    # Create missing
    for name in set(primary_experiments) - set(secondary_experiments):
        pe = primary_experiments[name]
        artifact_loc = _remap_artifact_location(pe.artifact_location)
        try:
            new_exp = secondary_ws.experiments.create_experiment(
                name=name,
                artifact_location=artifact_loc,
                tags=pe.tags,
            )
            report.experiments_created += 1
            logger.info("Created MLflow experiment", name=name)
        except Exception as exc:
            msg = f"Failed to create MLflow experiment '{name}': {exc}"
            logger.error(msg)
            report.experiments_failed += 1
            report.errors.append(msg)

    # Delete removed (soft-delete)
    for name in set(secondary_experiments) - set(primary_experiments):
        se = secondary_experiments[name]
        try:
            secondary_ws.experiments.delete_experiment(experiment_id=se.experiment_id)
            report.experiments_deleted += 1
            logger.info("Deleted MLflow experiment", name=name)
        except Exception as exc:
            msg = f"Failed to delete MLflow experiment '{name}': {exc}"
            logger.warning(msg)
            report.errors.append(msg)

    report.experiments_skipped += len(set(primary_experiments) & set(secondary_experiments))


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------

def sync_workspace_files(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    correlation_id: Optional[str] = None,
) -> SyncReport:
    """
    Sync workspace files (/Shared/) and MLflow experiments from primary to secondary.

    Args:
        primary_ws: Source workspace.
        secondary_ws: Target workspace.
        correlation_id: Run correlation ID.

    Returns:
        SyncReport with file and experiment counts.
    """
    cid = correlation_id or new_correlation_id()
    report = SyncReport()

    logger.info("Starting workspace files sync", correlation_id=cid)

    logger.info("Syncing workspace files")
    _sync_workspace_files(primary_ws, secondary_ws, report)

    logger.info("Syncing MLflow experiments")
    _sync_mlflow_experiments(primary_ws, secondary_ws, report)

    logger.info(
        "Workspace files sync complete",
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

    return sync_workspace_files(client.primary, client.secondary, correlation_id)


if __name__ == "__main__":
    import sys
    from utils.logger import initialize_logging
    initialize_logging()
    try:
        report = run_sync()
        print(f"Workspace files sync complete: {report.to_dict()}")
        sys.exit(0 if report.success else 1)
    except Exception as e:
        logger.error("Workspace files sync failed", error=str(e), exc_info=True)
        sys.exit(2)
