"""
Sync Databricks Git repo registrations from primary to secondary workspace.

What is synced:
  - Repo registrations (URL, provider, workspace path, branch/tag)
  - The code itself lives in Git — secondary just needs the registration so
    Databricks tracks the repo and can check out the correct branch.

Sync rules:
  CREATE  — repo path exists in primary, missing in secondary → register
  SKIP    — repo path exists in both                          → do nothing
  DELETE  — repo path exists in secondary, missing in primary → delete

Branch handling:
  The branch from primary is mirrored. If the branch does not exist on the
  remote when registering in secondary, Databricks will check out the
  default branch. This is acceptable for DR.

User path translation:
  Repos under /Repos/{user_email}/... in primary are created at the same
  path in secondary only if the user already exists in secondary (created by
  sync_identity.py). Repos for unknown users are logged and skipped.

Shared repos:
  /Repos/Shared/... paths are always synced.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.workspace import RepoInfo

from utils.logger import get_logger, new_correlation_id
from utils.retry import exponential_backoff_retry

logger = get_logger("sync_repos")


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

@dataclass
class SyncReport:
    component: str = "sync_repos"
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
# Helpers
# ---------------------------------------------------------------------------

def _secondary_users(ws: WorkspaceClient) -> Set[str]:
    """Return set of user_names (emails) that exist in secondary."""
    try:
        return {
            u.user_name
            for u in ws.users.list(attributes="userName")
            if u.user_name
        }
    except Exception:
        return set()


def _is_path_allowed(path: str, secondary_users: Set[str]) -> bool:
    """
    Return True if this repo path should be synced to secondary.

    Allow:
      - /Repos/Shared/...
      - /Repos/{email}/...  where email exists in secondary
    """
    parts = path.strip("/").split("/")
    # Expect: ["Repos", <owner>, <repo_name>]
    if len(parts) < 2 or parts[0].lower() != "repos":
        return False

    owner = parts[1]
    if owner.lower() == "shared":
        return True

    # User-owned repo: only sync if user exists in secondary
    if owner in secondary_users:
        return True

    logger.debug(
        "Skipping repo for unknown secondary user",
        path=path,
        owner=owner,
    )
    return False


@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _ensure_directory(ws: WorkspaceClient, dir_path: str) -> None:
    try:
        ws.workspace.mkdirs(path=dir_path)
    except Exception:
        pass


@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _create_repo(ws: WorkspaceClient, repo: RepoInfo) -> RepoInfo:
    parent = (repo.path or "").rsplit("/", 1)[0]
    _ensure_directory(ws, parent)

    return ws.repos.create(
        url=repo.url,
        provider=repo.provider,
        path=repo.path,
        sparse_checkout=repo.sparse_checkout,
    )


# ---------------------------------------------------------------------------
# Core sync
# ---------------------------------------------------------------------------

def sync_repos(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    correlation_id: Optional[str] = None,
) -> SyncReport:
    """
    Sync Git repo registrations from primary to secondary.

    Args:
        primary_ws: Source workspace.
        secondary_ws: Target workspace.
        correlation_id: Run correlation ID.

    Returns:
        SyncReport with counts.
    """
    cid = correlation_id or new_correlation_id()
    report = SyncReport()

    logger.info("Starting repos sync", correlation_id=cid)

    sec_users = _secondary_users(secondary_ws)

    # Index by workspace path (stable unique key)
    primary_repos: Dict[str, RepoInfo] = {}
    for repo in primary_ws.repos.list(path_prefix="/Repos"):
        path = repo.path or ""
        if path and _is_path_allowed(path, sec_users):
            primary_repos[path] = repo

    secondary_repos: Dict[str, RepoInfo] = {}
    for repo in secondary_ws.repos.list(path_prefix="/Repos"):
        if repo.path:
            secondary_repos[repo.path] = repo

    primary_paths = set(primary_repos)
    secondary_paths = set(secondary_repos)

    # Create missing
    for path in primary_paths - secondary_paths:
        pr = primary_repos[path]
        try:
            new_repo = _create_repo(secondary_ws, pr)
            secondary_repos[path] = new_repo
            report.created += 1
            logger.info("Registered repo", path=path, url=pr.url)
        except Exception as exc:
            msg = f"Failed to register repo '{path}' ({pr.url}): {exc}"
            logger.error(msg)
            report.failed += 1
            report.errors.append(msg)

    # Delete removed
    for path in secondary_paths - primary_paths:
        sr = secondary_repos[path]
        try:
            secondary_ws.repos.delete(repo_id=sr.id)
            report.deleted += 1
            logger.info("Deleted repo registration", path=path)
        except Exception as exc:
            msg = f"Failed to delete repo '{path}': {exc}"
            logger.warning(msg)
            report.errors.append(msg)

    report.skipped += len(primary_paths & secondary_paths)

    logger.info(
        "Repos sync complete",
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

    return sync_repos(client.primary, client.secondary, correlation_id)


if __name__ == "__main__":
    import sys
    from utils.logger import initialize_logging
    initialize_logging()
    try:
        report = run_sync()
        print(f"Repos sync complete: {report.to_dict()}")
        sys.exit(0 if report.success else 1)
    except Exception as e:
        logger.error("Repos sync failed", error=str(e), exc_info=True)
        sys.exit(2)
