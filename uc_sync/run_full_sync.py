"""
Full workspace DR sync orchestrator.

Runs all sync steps in phase order:

  Phase 1 — Identity          (users, groups, service principals)
  Phase 2 — Compute           (pools, policies, warehouses, clusters)
  Phase 3 — Jobs              (job definitions, schedules PAUSED, permissions)
  Phase 4 — SQL / BI          (secret scopes, SQL queries/alerts/dashboards, Lakeview)
  Phase 5 — Unity Catalog     (creds/locs, catalogs/schemas, tables, views, UC models)
  Phase 6 — Workspace Files   (repos, /Shared/ files, MLflow experiments)
  Phase 7 — Permissions       (workspace ACLs, UC grants — ALWAYS LAST)

Scheduling:
  Each step has a configurable interval: "hourly" or "daily".
  Set via env vars, e.g. SYNC_IDENTITY_INTERVAL=daily (default values below).

  Run mode is controlled by --interval-filter CLI flag:
    --interval-filter hourly  → only run steps whose interval is "hourly"
    --interval-filter daily   → run ALL steps regardless of interval
    (omit flag)               → run ALL steps (same as daily)

  Typical cron setup:
    */60 * * * *  python run_full_sync.py --interval-filter hourly
    0    2 * * *  python run_full_sync.py --interval-filter daily

Features:
  - Checkpoint-based resumption (state/sync_checkpoint.json)
  - Per-run JSON report written to logs/sync_report_{timestamp}.json
  - Teams webhook + Azure Monitor alerts on failure
  - Exit codes: 0=success  1=partial failure  2=critical failure
"""

from __future__ import annotations

import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import requests
from dotenv import load_dotenv

# Load .env from project root (one level up from uc_sync/)
load_dotenv(Path(__file__).parent.parent / ".env")

from utils.logger import get_logger, initialize_logging, new_correlation_id
from utils.workspace_client import DualWorkspaceClient

logger = get_logger("run_full_sync")

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------

STATE_DIR = Path("state")
STATE_DIR.mkdir(parents=True, exist_ok=True)

LOGS_DIR = Path("logs")
LOGS_DIR.mkdir(parents=True, exist_ok=True)

CHECKPOINT_FILE = STATE_DIR / "sync_checkpoint.json"

# ---------------------------------------------------------------------------
# Step definitions and default intervals
# ---------------------------------------------------------------------------

# Ordered list — dependency order is critical, do NOT reorder
STEPS: List[str] = [
    # Phase 1 — Identity (must be first; everything else references users/groups)
    "sync_identity",
    # Phase 2 — Compute (pools before policies before warehouses before clusters)
    "sync_compute",
    # Phase 3 — Jobs (depend on compute ID maps written by sync_compute)
    "sync_jobs",
    # Phase 4 — SQL / BI
    "sync_secret_scopes",
    "sync_sql",
    "sync_dashboards",
    # Phase 5 — Unity Catalog
    "sync_creds_and_locs",
    "sync_catalogs_schemas",
    "sync_tables",
    "sync_views",
    "sync_uc_models",
    # Phase 6 — Workspace Files
    "sync_repos",
    "sync_workspace_files",
    # Phase 7 — Permissions (ALWAYS LAST — all objects must exist first)
    "sync_workspace_acls",
    "sync_perms",
]

# Default interval per step.  Override via env vars (see STEP_INTERVAL_ENV below).
_DEFAULT_INTERVALS: Dict[str, str] = {
    "sync_identity":        "daily",
    "sync_compute":         "hourly",
    "sync_jobs":            "hourly",
    "sync_secret_scopes":   "daily",
    "sync_sql":             "hourly",
    "sync_dashboards":      "daily",
    "sync_creds_and_locs":  "hourly",
    "sync_catalogs_schemas":"hourly",
    "sync_tables":          "hourly",
    "sync_views":           "hourly",
    "sync_uc_models":       "daily",
    "sync_repos":           "hourly",
    "sync_workspace_files": "daily",
    "sync_workspace_acls":  "daily",
    "sync_perms":           "hourly",
}

# Env var name per step (e.g. SYNC_IDENTITY_INTERVAL=daily)
STEP_INTERVAL_ENV: Dict[str, str] = {
    step: f"SYNC_{step.upper().replace('SYNC_', '')}_INTERVAL"
    for step in STEPS
}

# Steps whose failure should halt the entire pipeline
CRITICAL_STEPS = {"sync_identity", "sync_compute", "sync_creds_and_locs"}


def _step_interval(step: str) -> str:
    """Return the configured interval for a step ('hourly' or 'daily')."""
    env_key = STEP_INTERVAL_ENV.get(step, "")
    return os.getenv(env_key, _DEFAULT_INTERVALS.get(step, "hourly")).lower()


def _steps_for_filter(interval_filter: Optional[str]) -> List[str]:
    """Return steps that should run given the interval filter."""
    if not interval_filter or interval_filter == "daily":
        return STEPS  # run everything
    # hourly filter: only steps configured as "hourly"
    return [s for s in STEPS if _step_interval(s) == "hourly"]


# ---------------------------------------------------------------------------
# Checkpoint management
# ---------------------------------------------------------------------------

def _load_checkpoint() -> Dict[str, Any]:
    if CHECKPOINT_FILE.exists():
        try:
            with open(CHECKPOINT_FILE) as f:
                return json.load(f)
        except Exception:
            pass
    return {"completed_steps": [], "correlation_id": None}


def _save_checkpoint(state: Dict[str, Any]) -> None:
    try:
        with open(CHECKPOINT_FILE, "w") as f:
            json.dump(state, f, indent=2)
    except Exception as exc:
        logger.warning("Failed to save checkpoint", error=str(exc))


def _clear_checkpoint() -> None:
    try:
        CHECKPOINT_FILE.unlink(missing_ok=True)
    except Exception:
        pass


# ---------------------------------------------------------------------------
# Alerting
# ---------------------------------------------------------------------------

def _send_alert(
    message: str,
    step: str,
    correlation_id: str,
    severity: str = "ERROR",
) -> None:
    webhook_url = os.getenv("TEAMS_WEBHOOK_URL", "")
    if not webhook_url:
        return
    try:
        payload = {
            "@type": "MessageCard",
            "@context": "http://schema.org/extensions",
            "themeColor": "FF0000" if severity == "CRITICAL" else "FFA500",
            "summary": f"DR Sync {severity}: {step}",
            "sections": [{
                "activityTitle": f"UC Sync {severity}: Step '{step}' failed",
                "activityText": message,
                "facts": [
                    {"name": "Correlation ID", "value": correlation_id},
                    {"name": "Step", "value": step},
                    {"name": "Time", "value": datetime.now(timezone.utc).isoformat()},
                ],
            }],
        }
        requests.post(webhook_url, json=payload, timeout=10)
    except Exception as exc:
        logger.warning("Failed to send Teams alert", error=str(exc))


# ---------------------------------------------------------------------------
# Step runners
# ---------------------------------------------------------------------------

def _run_step_identity(client: DualWorkspaceClient, cid: str) -> Dict[str, Any]:
    from sync_identity import sync_identity
    report = sync_identity(client.primary, client.secondary, cid)
    return {**report.to_dict(), "success": report.success}


def _run_step_compute(client: DualWorkspaceClient, cid: str) -> Dict[str, Any]:
    from sync_compute import sync_compute
    report = sync_compute(client.primary, client.secondary, cid)
    return {**report.to_dict(), "success": report.success}


def _run_step_jobs(client: DualWorkspaceClient, cid: str) -> Dict[str, Any]:
    from sync_jobs import sync_jobs
    report = sync_jobs(client.primary, client.secondary, cid)
    return {**report.to_dict(), "success": report.success}


def _run_step_secret_scopes(client: DualWorkspaceClient, cid: str) -> Dict[str, Any]:
    from sync_secret_scopes import sync_secret_scopes
    report = sync_secret_scopes(client.primary, client.secondary, cid)
    return {**report.to_dict(), "success": report.success}


def _run_step_sql(client: DualWorkspaceClient, cid: str) -> Dict[str, Any]:
    from sync_sql import sync_sql
    report = sync_sql(client.primary, client.secondary, cid)
    return {**report.to_dict(), "success": report.success}


def _run_step_dashboards(client: DualWorkspaceClient, cid: str) -> Dict[str, Any]:
    from sync_dashboards import sync_dashboards
    report = sync_dashboards(client.primary, client.secondary, cid)
    return {**report.to_dict(), "success": report.success}


def _run_step_creds_locs(client: DualWorkspaceClient, cid: str) -> Dict[str, Any]:
    from sync_creds_and_locs import sync_storage_credentials, sync_external_locations
    cred_report = sync_storage_credentials(client.primary, client.secondary, cid)
    loc_report = sync_external_locations(client.primary, client.secondary, cid)
    return {
        "credentials": cred_report.to_dict(),
        "locations": loc_report.to_dict(),
        "success": cred_report.success and loc_report.success,
    }


def _run_step_catalogs_schemas(client: DualWorkspaceClient, cid: str) -> Dict[str, Any]:
    from sync_catalogs_schemas import sync_catalogs_and_schemas
    report = sync_catalogs_and_schemas(client.primary, client.secondary, cid)
    return {**report.to_dict(), "success": report.success}


def _run_step_tables(client: DualWorkspaceClient, cid: str) -> Dict[str, Any]:
    from sync_tables import TableSyncer
    syncer = TableSyncer(
        primary_ws=client.primary,
        secondary_ws=client.secondary,
        parallelism=int(os.getenv("SYNC_PARALLELISM", "10")),
        rpo_threshold_hours=float(os.getenv("RPO_THRESHOLD_HOURS", "1")),
    )
    report = syncer.run(correlation_id=cid)
    return {**report.to_dict(), "success": report.success}


def _run_step_views(client: DualWorkspaceClient, cid: str) -> Dict[str, Any]:
    from sync_views import sync_views
    report = sync_views(client.primary, client.secondary, cid)
    return {**report.to_dict(), "success": report.success}


def _run_step_uc_models(client: DualWorkspaceClient, cid: str) -> Dict[str, Any]:
    from sync_uc_models import sync_uc_models
    report = sync_uc_models(client.primary, client.secondary, cid)
    return {**report.to_dict(), "success": report.success}


def _run_step_repos(client: DualWorkspaceClient, cid: str) -> Dict[str, Any]:
    from sync_repos import sync_repos
    report = sync_repos(client.primary, client.secondary, cid)
    return {**report.to_dict(), "success": report.success}


def _run_step_workspace_files(client: DualWorkspaceClient, cid: str) -> Dict[str, Any]:
    from sync_workspace_files import sync_workspace_files
    report = sync_workspace_files(client.primary, client.secondary, cid)
    return {**report.to_dict(), "success": report.success}


def _run_step_workspace_acls(client: DualWorkspaceClient, cid: str) -> Dict[str, Any]:
    from sync_workspace_acls import sync_workspace_acls
    report = sync_workspace_acls(client.primary, client.secondary, cid)
    return {**report.to_dict(), "success": report.success}


def _run_step_perms(client: DualWorkspaceClient, cid: str) -> Dict[str, Any]:
    from sync_perms import sync_permissions
    report = sync_permissions(client.primary, client.secondary, cid)
    return {**report.to_dict(), "success": report.success}


STEP_RUNNERS: Dict[str, Callable[[DualWorkspaceClient, str], Dict[str, Any]]] = {
    "sync_identity":        _run_step_identity,
    "sync_compute":         _run_step_compute,
    "sync_jobs":            _run_step_jobs,
    "sync_secret_scopes":   _run_step_secret_scopes,
    "sync_sql":             _run_step_sql,
    "sync_dashboards":      _run_step_dashboards,
    "sync_creds_and_locs":  _run_step_creds_locs,
    "sync_catalogs_schemas":_run_step_catalogs_schemas,
    "sync_tables":          _run_step_tables,
    "sync_views":           _run_step_views,
    "sync_uc_models":       _run_step_uc_models,
    "sync_repos":           _run_step_repos,
    "sync_workspace_files": _run_step_workspace_files,
    "sync_workspace_acls":  _run_step_workspace_acls,
    "sync_perms":           _run_step_perms,
}


# ---------------------------------------------------------------------------
# Main orchestrator
# ---------------------------------------------------------------------------

def run_full_sync(
    resume: bool = True,
    force_step: Optional[str] = None,
    interval_filter: Optional[str] = None,
) -> int:
    """
    Execute the full workspace DR sync pipeline.

    Args:
        resume:          Resume from checkpoint if a previous run was interrupted.
        force_step:      Start from this specific step (ignores checkpoint).
        interval_filter: 'hourly' → only hourly steps; 'daily' / None → all steps.

    Returns:
        Exit code: 0=success, 1=partial failure, 2=critical failure.
    """
    initialize_logging()

    # Resolve which steps to run based on interval filter
    candidate_steps = _steps_for_filter(interval_filter)

    # Load or create checkpoint
    checkpoint = _load_checkpoint() if resume else {"completed_steps": [], "correlation_id": None}
    correlation_id: str = checkpoint.get("correlation_id") or new_correlation_id()
    checkpoint["correlation_id"] = correlation_id
    completed_steps: List[str] = checkpoint.get("completed_steps", [])

    logger.info(
        "Starting full sync",
        correlation_id=correlation_id,
        resume=resume,
        interval_filter=interval_filter or "all",
        candidate_steps=len(candidate_steps),
        completed_steps=completed_steps,
    )

    # Build final execution list
    if force_step:
        if force_step not in STEPS:
            logger.error("Unknown step", step=force_step)
            return 2
        idx = STEPS.index(force_step)
        steps_to_run = [s for s in STEPS[idx:] if s in candidate_steps]
    else:
        steps_to_run = [s for s in candidate_steps if s not in completed_steps]

    if not steps_to_run:
        logger.info("No steps to run — all candidate steps already completed")
        _clear_checkpoint()
        return 0

    logger.info("Steps to execute", steps=steps_to_run, total=len(steps_to_run))

    # Initialise workspace clients
    try:
        client = DualWorkspaceClient.from_env()
        health = client.health_check()
        if not all(health.values()):
            unhealthy = [k for k, v in health.items() if not v]
            logger.error("Workspace health check failed", unhealthy=unhealthy)
            return 2
    except Exception as exc:
        logger.error("Failed to initialise workspace clients", error=str(exc))
        return 2

    # Execute steps
    start_time = time.time()
    step_results: Dict[str, Any] = {}
    had_partial_failure = False
    critical_failure = False

    for step in steps_to_run:
        logger.info("Executing step", step=step, correlation_id=correlation_id)
        step_start = time.time()

        runner = STEP_RUNNERS.get(step)
        if not runner:
            logger.error("No runner registered for step", step=step)
            continue

        try:
            result = runner(client, correlation_id)
            duration = round(time.time() - step_start, 2)
            success = result.get("success", True)

            step_results[step] = {
                **result,
                "duration_seconds": duration,
                "status": "success" if success else "partial_failure",
            }

            if success:
                logger.info("Step completed successfully", step=step, duration_seconds=duration)
            else:
                had_partial_failure = True
                logger.warning("Step completed with failures", step=step, result=result)
                _send_alert(
                    message=f"Step {step} completed with failures",
                    step=step,
                    correlation_id=correlation_id,
                    severity="WARNING",
                )

            completed_steps.append(step)
            checkpoint["completed_steps"] = completed_steps
            _save_checkpoint(checkpoint)

        except Exception as exc:
            duration = round(time.time() - step_start, 2)
            error_msg = str(exc)

            logger.error(
                "Step failed with exception",
                step=step,
                error=error_msg,
                duration_seconds=duration,
            )

            step_results[step] = {
                "status": "critical_failure",
                "error": error_msg,
                "duration_seconds": duration,
                "success": False,
            }

            if step in CRITICAL_STEPS:
                critical_failure = True
                _send_alert(
                    message=f"CRITICAL: Step {step} failed — pipeline halted. Error: {error_msg}",
                    step=step,
                    correlation_id=correlation_id,
                    severity="CRITICAL",
                )
                logger.error("Critical step failed — halting pipeline", step=step)
                _save_checkpoint(checkpoint)
                break
            else:
                had_partial_failure = True
                _send_alert(
                    message=f"Step {step} failed: {error_msg}",
                    step=step,
                    correlation_id=correlation_id,
                )
                # Mark as attempted so resume skips it
                completed_steps.append(step)
                checkpoint["completed_steps"] = completed_steps
                _save_checkpoint(checkpoint)

    # Write final report
    total_duration = round(time.time() - start_time, 2)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    report_path = LOGS_DIR / f"sync_report_{timestamp}.json"

    overall_status = (
        "critical_failure" if critical_failure
        else "partial_failure" if had_partial_failure
        else "success"
    )

    final_report = {
        "correlation_id": correlation_id,
        "interval_filter": interval_filter or "all",
        "start_time": datetime.fromtimestamp(start_time, tz=timezone.utc).isoformat(),
        "end_time": datetime.now(timezone.utc).isoformat(),
        "total_duration_seconds": total_duration,
        "steps_executed": list(step_results.keys()),
        "step_results": step_results,
        "overall_status": overall_status,
    }

    try:
        with open(report_path, "w") as f:
            json.dump(final_report, f, indent=2)
        logger.info("Final report written", path=str(report_path))
    except Exception as exc:
        logger.warning("Failed to write final report", error=str(exc))

    if critical_failure:
        logger.error(
            "Sync pipeline failed critically",
            correlation_id=correlation_id,
            duration_seconds=total_duration,
        )
        return 2

    if had_partial_failure:
        logger.warning(
            "Sync pipeline completed with partial failures",
            correlation_id=correlation_id,
            duration_seconds=total_duration,
        )
        _clear_checkpoint()
        return 1

    logger.info(
        "Sync pipeline completed successfully",
        correlation_id=correlation_id,
        duration_seconds=total_duration,
    )
    _clear_checkpoint()
    return 0


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description="Run full workspace DR sync pipeline",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Phases executed in order:
  Phase 1  sync_identity          Users, groups, group memberships, service principals
  Phase 2  sync_compute           Instance pools, cluster policies, SQL warehouses, clusters
  Phase 3  sync_jobs              Job definitions (schedules PAUSED), job permissions
  Phase 4  sync_secret_scopes     AKV-backed secret scope definitions + ACLs
           sync_sql               SQL queries, alerts, legacy dashboards
           sync_dashboards        Lakeview (AI/BI) dashboards
  Phase 5  sync_creds_and_locs    UC storage credentials + external locations
           sync_catalogs_schemas  UC catalogs and schemas
           sync_tables            Delta tables via DEEP CLONE (parallel)
           sync_views             Views (topologically sorted)
           sync_uc_models         Registered ML models (metadata only)
  Phase 6  sync_repos             Git repo registrations
           sync_workspace_files   /Shared/ files, notebooks, MLflow experiments
  Phase 7  sync_workspace_acls    Workspace object ACLs (LAST - objects must exist)
           sync_perms             UC grants (LAST - objects must exist)

Scheduling example (crontab):
  */60 * * * *  cd /opt/uc_sync && python run_full_sync.py --interval-filter hourly
  0    2  * * *  cd /opt/uc_sync && python run_full_sync.py --interval-filter daily
        """,
    )
    parser.add_argument(
        "--no-resume",
        action="store_true",
        help="Ignore checkpoint and run all steps from the beginning",
    )
    parser.add_argument(
        "--from-step",
        choices=STEPS,
        metavar="STEP",
        help="Start execution from a specific step (ignores checkpoint)",
    )
    parser.add_argument(
        "--interval-filter",
        choices=["hourly", "daily"],
        default=None,
        help=(
            "hourly: only run steps configured as hourly. "
            "daily: run all steps. "
            "Default: run all steps."
        ),
    )
    parser.add_argument(
        "--list-steps",
        action="store_true",
        help="Print all steps with their configured intervals and exit",
    )

    args = parser.parse_args()

    if args.list_steps:
        print(f"{'Step':<30} {'Interval':<10} {'Phase'}")
        print("-" * 55)
        phase_map = {
            "sync_identity": "1 - Identity",
            "sync_compute": "2 - Compute",
            "sync_jobs": "3 - Jobs",
            "sync_secret_scopes": "4 - SQL/BI",
            "sync_sql": "4 - SQL/BI",
            "sync_dashboards": "4 - SQL/BI",
            "sync_creds_and_locs": "5 - Unity Catalog",
            "sync_catalogs_schemas": "5 - Unity Catalog",
            "sync_tables": "5 - Unity Catalog",
            "sync_views": "5 - Unity Catalog",
            "sync_uc_models": "5 - Unity Catalog",
            "sync_repos": "6 - Workspace Files",
            "sync_workspace_files": "6 - Workspace Files",
            "sync_workspace_acls": "7 - Permissions",
            "sync_perms": "7 - Permissions",
        }
        for step in STEPS:
            interval = _step_interval(step)
            phase = phase_map.get(step, "")
            print(f"{step:<30} {interval:<10} {phase}")
        sys.exit(0)

    exit_code = run_full_sync(
        resume=not args.no_resume,
        force_step=args.from_step,
        interval_filter=args.interval_filter,
    )
    sys.exit(exit_code)
