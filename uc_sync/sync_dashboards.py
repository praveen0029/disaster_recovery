"""
Sync Lakeview (AI/BI) dashboards from primary to secondary workspace.

Lakeview dashboards are stored as workspace files with the `.lvdash.json`
extension. This module:
  1. Recursively scans the primary workspace for .lvdash.json files
  2. Exports each dashboard's raw JSON content
  3. Creates or skips the same path in secondary (never overwrites)
  4. Deletes from secondary paths not present in primary

Scanned root paths (configurable via DASHBOARD_SYNC_ROOTS env var,
comma-separated; default: /Shared):
  /Shared — shared workspace content visible to all users

Paths intentionally excluded:
  /Repos  — handled by sync_repos.py
  /Users  — per-user content, not shared

Sync rules:
  CREATE  — path exists in primary, missing in secondary → export + import
  SKIP    — path exists in both                          → do nothing
  DELETE  — path exists in secondary, missing in primary → delete
"""

from __future__ import annotations

import base64
import os
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.workspace import ExportFormat, ImportFormat, Language

from utils.logger import get_logger, new_correlation_id
from utils.retry import exponential_backoff_retry

logger = get_logger("sync_dashboards")

LVDASH_SUFFIX = ".lvdash.json"

_DEFAULT_SYNC_ROOTS = ["/Shared"]


def _sync_roots() -> List[str]:
    raw = os.getenv("DASHBOARD_SYNC_ROOTS", "")
    if raw.strip():
        return [r.strip() for r in raw.split(",") if r.strip()]
    return _DEFAULT_SYNC_ROOTS


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

@dataclass
class SyncReport:
    component: str = "sync_dashboards"
    created: int = 0
    deleted: int = 0
    skipped: int = 0
    failed: int = 0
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
            "success": self.success,
            "error_count": len(self.errors),
        }


# ---------------------------------------------------------------------------
# Workspace traversal
# ---------------------------------------------------------------------------

def _list_lvdash_paths(ws: WorkspaceClient, root: str) -> Set[str]:
    """Recursively find all .lvdash.json paths under root."""
    paths: Set[str] = set()
    try:
        items = list(ws.workspace.list(path=root, recursive=True))
    except Exception as exc:
        logger.warning("Failed to list workspace path", path=root, error=str(exc))
        return paths

    for item in items:
        path = item.path or ""
        if path.endswith(LVDASH_SUFFIX):
            paths.add(path)

    return paths


# ---------------------------------------------------------------------------
# Export / import
# ---------------------------------------------------------------------------

@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _export_dashboard(ws: WorkspaceClient, path: str) -> Optional[bytes]:
    """Export a Lakeview dashboard as raw bytes."""
    try:
        result = ws.workspace.export(path=path, format=ExportFormat.AUTO)
        content = result.content
        if not content:
            return None
        # SDK returns base64-encoded content
        if isinstance(content, str):
            return base64.b64decode(content)
        return content
    except Exception as exc:
        logger.warning("Failed to export dashboard", path=path, error=str(exc))
        return None


@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _ensure_directory(ws: WorkspaceClient, dir_path: str) -> None:
    """Create workspace directory if it does not exist."""
    if dir_path in ("/", ""):
        return
    try:
        ws.workspace.mkdirs(path=dir_path)
    except Exception:
        pass  # mkdirs is idempotent; ignore if already exists


@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _import_dashboard(ws: WorkspaceClient, path: str, content: bytes) -> None:
    """Import a Lakeview dashboard into the workspace."""
    parent = path.rsplit("/", 1)[0]
    _ensure_directory(ws, parent)

    ws.workspace.import_(
        path=path,
        content=base64.b64encode(content).decode("utf-8"),
        format=ImportFormat.AUTO,
        overwrite=False,
    )


# ---------------------------------------------------------------------------
# Core sync
# ---------------------------------------------------------------------------

def sync_dashboards(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    correlation_id: Optional[str] = None,
) -> SyncReport:
    """
    Sync Lakeview dashboards from primary to secondary.

    Args:
        primary_ws: Source workspace.
        secondary_ws: Target workspace.
        correlation_id: Run correlation ID.

    Returns:
        SyncReport with counts.
    """
    cid = correlation_id or new_correlation_id()
    report = SyncReport()
    roots = _sync_roots()

    logger.info("Starting Lakeview dashboard sync", correlation_id=cid, roots=roots)

    for root in roots:
        logger.info("Scanning root for dashboards", root=root)

        primary_paths = _list_lvdash_paths(primary_ws, root)
        secondary_paths = _list_lvdash_paths(secondary_ws, root)

        # Create missing
        for path in primary_paths - secondary_paths:
            content = _export_dashboard(primary_ws, path)
            if content is None:
                msg = f"Could not export dashboard '{path}' from primary"
                logger.warning(msg)
                report.failed += 1
                report.errors.append(msg)
                continue
            try:
                _import_dashboard(secondary_ws, path, content)
                report.created += 1
                logger.info("Created Lakeview dashboard", path=path)
            except Exception as exc:
                msg = f"Failed to import dashboard '{path}': {exc}"
                logger.error(msg)
                report.failed += 1
                report.errors.append(msg)

        # Delete removed
        for path in secondary_paths - primary_paths:
            try:
                secondary_ws.workspace.delete(path=path, recursive=False)
                report.deleted += 1
                logger.info("Deleted Lakeview dashboard", path=path)
            except Exception as exc:
                msg = f"Failed to delete dashboard '{path}': {exc}"
                logger.warning(msg)
                report.errors.append(msg)

        report.skipped += len(primary_paths & secondary_paths)

    logger.info(
        "Lakeview dashboard sync complete",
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

    return sync_dashboards(client.primary, client.secondary, correlation_id)


if __name__ == "__main__":
    import sys
    from utils.logger import initialize_logging
    initialize_logging()
    try:
        report = run_sync()
        print(f"Dashboard sync complete: {report.to_dict()}")
        sys.exit(0 if report.success else 1)
    except Exception as e:
        logger.error("Dashboard sync failed", error=str(e), exc_info=True)
        sys.exit(2)
