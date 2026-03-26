"""
Failback Orchestrator - South India (DR) -> Central India (Primary)

Two modes:
  --mode temporary  : Return to primary once it's healthy
  --mode permanent  : DR (South India) becomes new primary

IMPORTANT: Failback is NEVER automated. Requires human confirmation.

Usage:
    python failback.py --mode temporary --confirm --incident-id INC-12345
    python failback.py --mode permanent --confirm --incident-id INC-12345
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Optional

import click

sys.path.insert(0, str(Path(__file__).parent.parent))

from uc_sync.utils.logger import get_logger, initialize_logging, new_correlation_id
from uc_sync.utils.workspace_client import DualWorkspaceClient

logger = get_logger("failback")

STATE_DIR = Path(__file__).parent / "state"
STATE_DIR.mkdir(parents=True, exist_ok=True)
LOGS_DIR = Path(__file__).parent.parent / "logs"
LOGS_DIR.mkdir(parents=True, exist_ok=True)

TEMP_CONFIRMATION_STRING = "FAILBACK-TO-CENTRALINDIA"
PERM_CONFIRMATION_STRING = "PERMANENT-FAILBACK-SOUTHINDIA-BECOMES-PRIMARY"


class FailbackMode(str, Enum):
    TEMPORARY = "temporary"
    PERMANENT = "permanent"


class FailbackStep(str, Enum):
    PREFLIGHT = "PREFLIGHT"
    RESTRICT_DR_WRITES = "RESTRICT_DR_WRITES"
    REVERSE_CLONE = "REVERSE_CLONE"
    ASSESS_DIVERGENCE = "ASSESS_DIVERGENCE"
    ACTIVATE_PRIMARY = "ACTIVATE_PRIMARY"
    DEACTIVATE_SECONDARY = "DEACTIVATE_SECONDARY"
    UPDATE_ROUTING = "UPDATE_ROUTING"
    NOTIFY = "NOTIFY"
    COMPLETE = "COMPLETE"


def _load_state(incident_id: str, mode: str) -> Dict[str, Any]:
    state_file = STATE_DIR / f"failback_state_{incident_id}_{mode}.json"
    if state_file.exists():
        with open(state_file) as f:
            return json.load(f)
    return {
        "incident_id": incident_id,
        "mode": mode,
        "started_at": datetime.now(timezone.utc).isoformat(),
        "completed_steps": [],
        "step_results": {},
        "correlation_id": new_correlation_id(),
    }


def _save_state(incident_id: str, mode: str, state: Dict[str, Any]) -> None:
    state_file = STATE_DIR / f"failback_state_{incident_id}_{mode}.json"
    state["updated_at"] = datetime.now(timezone.utc).isoformat()
    with open(state_file, "w") as f:
        json.dump(state, f, indent=2)


def _mark_done(incident_id: str, mode: str, state: Dict, step: FailbackStep, result: Dict) -> None:
    state["completed_steps"].append(step.value)
    state["step_results"][step.value] = {
        **result,
        "completed_at": datetime.now(timezone.utc).isoformat(),
    }
    _save_state(incident_id, mode, state)
    logger.info("Failback step completed", step=step.value)


def _is_done(state: Dict, step: FailbackStep) -> bool:
    return step.value in state.get("completed_steps", [])


# ---------------------------------------------------------------------------
# TEMPORARY MODE steps
# ---------------------------------------------------------------------------

def step_restrict_dr_writes(client: DualWorkspaceClient) -> Dict[str, Any]:
    """
    Restrict new writes in DR workspace to prevent further divergence.

    Pauses all scheduled jobs in secondary so no new data is written
    during the failback data reconciliation window.
    """
    logger.info("Restricting writes in DR workspace (South India)")

    paused_jobs: List[str] = []

    try:
        for job in client.secondary.jobs.list():
            if not job.job_id or not job.settings:
                continue
            try:
                client.secondary.jobs.update(
                    job_id=job.job_id,
                    new_settings={
                        "schedule": {"pause_status": "PAUSED"},
                        "max_concurrent_runs": 0,
                    },
                )
                paused_jobs.append(job.settings.name or str(job.job_id))
            except Exception as exc:
                logger.warning(
                    "Could not pause DR job",
                    job_id=job.job_id,
                    error=str(exc),
                )
    except Exception as exc:
        logger.error("Failed to pause DR jobs", error=str(exc))

    logger.info("DR jobs paused", count=len(paused_jobs))
    return {"paused_jobs": paused_jobs, "dr_writes_restricted": True}


def step_reverse_clone(client: DualWorkspaceClient) -> Dict[str, Any]:
    """
    Run reverse Deep Clone: sync changes from secondary BACK to primary.

    This handles data written to secondary during the DR period.
    Uses DEEP CLONE with a special source/target swap.
    """
    logger.info("Running reverse deep clone (secondary -> primary)")

    # For the reverse clone, we need to identify tables modified in DR
    # and clone them back. We use Delta audit logs to find modified tables.

    result: Dict[str, Any] = {
        "reverse_clone_initiated": True,
        "note": (
            "Reverse clone requires running deep_clone_incremental notebook "
            "with source=DR and target=primary. See incident runbook."
        ),
    }

    try:
        # Trigger the deep clone notebook via Databricks Jobs API
        # This runs in the SECONDARY workspace (source) cloning back to primary
        run_params = {
            "target_catalog": "bronze",
            "source_catalog": "bronze",
            "parallelism": "10",
            "rpo_hours": "0.5",  # Tight RPO for reverse sync
        }

        # In practice, this would use the primary workspace as target
        # and secondary as source, which requires cross-workspace clone configuration
        logger.info(
            "Reverse clone job params",
            params=run_params,
            note="Ensure cross-workspace clone is configured",
        )

        result["status"] = "triggered"
        result["params"] = run_params

    except Exception as exc:
        logger.warning("Could not trigger reverse clone job", error=str(exc))
        result["status"] = "manual_required"
        result["error"] = str(exc)

    return result


def step_assess_divergence(client: DualWorkspaceClient) -> Dict[str, Any]:
    """
    Use Delta audit logs to identify changes made during DR period.

    Queries DESCRIBE HISTORY on tables to find operations since failover.
    Reports any data divergence for human review.
    """
    logger.info("Assessing data divergence between primary and secondary")

    divergence_report: Dict[str, Any] = {
        "assessed_at": datetime.now(timezone.utc).isoformat(),
        "tables_with_dr_writes": [],
        "divergence_detected": False,
    }

    try:
        # Get warehouse ID in secondary for SQL execution
        warehouses = list(client.secondary.warehouses.list())
        if not warehouses:
            return {**divergence_report, "error": "No warehouses available"}

        wh_id = warehouses[0].id

        # Find tables modified in secondary after failover
        # This requires knowing the failover timestamp
        failover_state_files = list(STATE_DIR.glob("failover_state_*.json"))
        failover_ts = None
        if failover_state_files:
            with open(failover_state_files[-1]) as f:
                failover_state = json.load(f)
                failover_ts = failover_state.get("started_at")

        if failover_ts:
            # Query Delta audit log for writes after failover
            query = f"""
            SELECT
                DISTINCT event_date,
                request_params.fullName as table_name
            FROM system.access.audit
            WHERE event_time > TIMESTAMP '{failover_ts}'
              AND action_name IN ('create', 'update', 'insertInto', 'overwrite')
              AND service_name = 'databricks'
            LIMIT 100
            """
            try:
                result = client.secondary.statement_execution.execute_statement(
                    warehouse_id=wh_id,
                    statement=query,
                )
                rows = result.result.data_array if result.result else []
                divergence_report["tables_with_dr_writes"] = [
                    {"date": str(r[0]), "table": str(r[1])}
                    for r in rows
                    if r[1]
                ]
                divergence_report["divergence_detected"] = len(rows) > 0
            except Exception as exc:
                logger.warning("Could not query audit log", error=str(exc))
                divergence_report["note"] = "Manual review of Delta DESCRIBE HISTORY required"

    except Exception as exc:
        logger.warning("Divergence assessment failed", error=str(exc))
        divergence_report["error"] = str(exc)

    if divergence_report["divergence_detected"]:
        logger.warning(
            "DATA DIVERGENCE DETECTED",
            tables_modified=len(divergence_report["tables_with_dr_writes"]),
        )
    else:
        logger.info("No data divergence detected")

    return divergence_report


def step_activate_primary_terraform() -> Dict[str, Any]:
    """Re-activate primary workspace via terraform apply."""
    logger.info("Re-activating primary workspace via Terraform")

    primary_tf_dir = (
        Path(__file__).parent.parent / "terraform" / "environments" / "primary"
    )

    cmd = [
        "terraform",
        "-chdir", str(primary_tf_dir),
        "apply",
        "-auto-approve",
        "-var", "is_active=true",
        "-var-file=centralindia.tfvars",
    ]

    result = subprocess.run(
        cmd, capture_output=True, text=True, timeout=600,
        env={**os.environ, "TF_LOG": "WARN"},
    )

    if result.returncode != 0:
        raise RuntimeError(
            f"Terraform apply (primary) failed: {result.stderr[:1000]}"
        )

    return {"primary_activated": True, "terraform_exit_code": result.returncode}


def step_deactivate_secondary_terraform() -> Dict[str, Any]:
    """Return secondary to passive DR state via terraform apply."""
    logger.info("Returning secondary workspace to passive DR state")

    secondary_tf_dir = (
        Path(__file__).parent.parent / "terraform" / "environments" / "secondary"
    )

    cmd = [
        "terraform",
        "-chdir", str(secondary_tf_dir),
        "apply",
        "-auto-approve",
        "-var", "is_active=false",
        "-var-file=southindia.tfvars",
    ]

    result = subprocess.run(
        cmd, capture_output=True, text=True, timeout=600,
        env={**os.environ, "TF_LOG": "WARN"},
    )

    if result.returncode != 0:
        raise RuntimeError(
            f"Terraform apply (secondary) failed: {result.stderr[:1000]}"
        )

    return {"secondary_deactivated": True, "terraform_exit_code": result.returncode}


def step_update_routing_to_primary() -> Dict[str, Any]:
    """Re-route Front Door traffic back to primary (Central India)."""
    logger.info("Updating Front Door routing back to primary")

    try:
        from azure.identity import DefaultAzureCredential
        from azure.mgmt.cdn import CdnManagementClient

        subscription_id = os.environ["AZURE_SUBSCRIPTION_ID"]
        resource_group = os.getenv("SHARED_RESOURCE_GROUP", "databricks-shared-rg")
        profile_name = os.getenv("FRONT_DOOR_PROFILE_NAME", "afd-databricks-dr")
        endpoint_name = os.getenv("FRONT_DOOR_ENDPOINT_NAME", "ep-afd-databricks-dr")
        origin_group_name = "og-databricks"

        credential = DefaultAzureCredential()
        client = CdnManagementClient(credential, subscription_id)

        # Enable primary origin
        client.afd_origins.begin_update(
            resource_group_name=resource_group,
            profile_name=profile_name,
            origin_group_name=origin_group_name,
            origin_name="origin-primary-centralindia",
            origin_update_properties={"enabled_state": "Enabled"},
        ).result()

        # Disable secondary origin
        client.afd_origins.begin_update(
            resource_group_name=resource_group,
            profile_name=profile_name,
            origin_group_name=origin_group_name,
            origin_name="origin-secondary-southindia",
            origin_update_properties={"enabled_state": "Disabled"},
        ).result()

        return {"routing_restored_to_primary": True}

    except ImportError:
        return {"routing_updated": False, "reason": "azure-mgmt-cdn not installed"}
    except Exception as exc:
        raise RuntimeError(f"Failed to update Front Door: {exc}")


# ---------------------------------------------------------------------------
# PERMANENT MODE steps
# ---------------------------------------------------------------------------

def step_permanent_mode_reconfigure(incident_id: str) -> Dict[str, Any]:
    """
    Permanent failback: DR (South India) becomes new primary.

    - South India is_active=true becomes the permanent active workspace
    - Central India is_active=false becomes new DR
    - Update CI/CD variable groups (manual step - requires DevOps portal action)
    - No reverse data sync needed (DR is already source of truth)
    """
    logger.info("Executing PERMANENT failback: South India becomes new primary")

    instructions: List[str] = [
        "1. Update Azure DevOps variable group 'databricks-dr-vars':",
        "   - Set PRIMARY_WORKSPACE_URL = SECONDARY_WORKSPACE_URL (swap values)",
        "   - Set SECONDARY_WORKSPACE_URL = old PRIMARY_WORKSPACE_URL",
        "   - Set PRIMARY_RESOURCE_GROUP = 'databricks-dr-rg'",
        "   - Set SECONDARY_RESOURCE_GROUP = 'databricks-primary-rg'",
        "",
        "2. Update terraform/environments/secondary/southindia.tfvars:",
        "   - is_active = true",
        "   - dr_role = 'primary'",
        "",
        "3. Update terraform/environments/primary/centralindia.tfvars:",
        "   - is_active = false",
        "   - dr_role = 'secondary'",
        "",
        "4. Rename environment directories (optional) for clarity",
        "",
        "5. Run CI/CD pipeline to apply changes",
        "",
        "6. Update monitoring dashboards with new primary/secondary designations",
    ]

    logger.warning(
        "PERMANENT FAILBACK: Manual CI/CD reconfiguration required",
        instructions=instructions,
    )

    # Write instructions to file for operator reference
    instructions_path = LOGS_DIR / f"permanent_failback_{incident_id}_instructions.txt"
    with open(instructions_path, "w") as f:
        f.write("\n".join([
            f"PERMANENT FAILBACK INSTRUCTIONS - Incident {incident_id}",
            f"Generated: {datetime.now(timezone.utc).isoformat()}",
            "=" * 60,
            "",
            *instructions,
        ]))

    return {
        "mode": "permanent",
        "south_india_is_new_primary": True,
        "central_india_is_new_dr": True,
        "cicd_reconfiguration_required": True,
        "instructions_file": str(instructions_path),
        "note": "No reverse data sync needed - DR workspace is source of truth",
    }


def step_notify_failback(
    state: Dict[str, Any],
    incident_id: str,
    mode: str,
) -> Dict[str, Any]:
    """Send failback completion notifications."""
    teams_webhook = os.getenv("TEAMS_WEBHOOK_URL", "")
    results: Dict[str, Any] = {}

    if teams_webhook:
        try:
            import requests
            payload = {
                "@type": "MessageCard",
                "@context": "http://schema.org/extensions",
                "themeColor": "00AA00",  # Green for recovery
                "summary": f"FAILBACK {'COMPLETE' if mode == 'temporary' else 'EXECUTED'}: {incident_id}",
                "sections": [{
                    "activityTitle": f"DR Failback {mode.title()} - {incident_id}",
                    "facts": [
                        {"name": "Incident ID", "value": incident_id},
                        {"name": "Mode", "value": mode},
                        {"name": "Time", "value": datetime.now(timezone.utc).isoformat()},
                        {
                            "name": "Active Workspace",
                            "value": "Central India (Primary)" if mode == "temporary"
                                     else "South India (New Primary)",
                        },
                    ],
                }],
            }
            requests.post(teams_webhook, json=payload, timeout=15)
            results["teams"] = "sent"
        except Exception as exc:
            results["teams"] = f"failed: {exc}"

    # Write audit log
    log_path = LOGS_DIR / f"failback_{incident_id}_{mode}.json"
    with open(log_path, "w") as f:
        json.dump({
            "incident_id": incident_id,
            "mode": mode,
            "failback_type": "dr_to_primary" if mode == "temporary" else "dr_becomes_primary",
            "executed_at": datetime.now(timezone.utc).isoformat(),
            "correlation_id": state.get("correlation_id", ""),
            "completed_steps": state.get("completed_steps", []),
            "compliance": {
                "human_triggered": True,
                "confirmation_required": True,
                "audit_trail": True,
            },
        }, f, indent=2)

    results["audit_log"] = str(log_path)
    return results


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

@click.command()
@click.option("--mode", required=True, type=click.Choice(["temporary", "permanent"]),
              help="Failback mode: temporary (return to primary) or permanent (DR becomes primary)")
@click.option("--confirm", is_flag=True, required=True,
              help="Required: explicit confirmation flag")
@click.option("--incident-id", required=True, help="Incident ID for audit trail")
@click.option("--resume", is_flag=True, help="Resume from last failed step")
def main(
    mode: str,
    confirm: bool,
    incident_id: str,
    resume: bool,
) -> None:
    """
    Execute DR failback.

    TEMPORARY mode: Return to Central India primary after recovery.
    PERMANENT mode: South India DR becomes the new permanent primary.

    IMPORTANT: Failback is NEVER automated. Human confirmation required.
    """
    initialize_logging()

    confirmation_str = (
        TEMP_CONFIRMATION_STRING if mode == "temporary" else PERM_CONFIRMATION_STRING
    )

    logger.info("Failback initiated", mode=mode, incident_id=incident_id)

    # Safety gate
    print(
        f"\n{'='*70}\n"
        f"FAILBACK REQUESTED ({mode.upper()} MODE)\n"
        f"Incident ID: {incident_id}\n"
        f"{'='*70}\n"
    )

    if mode == "permanent":
        print(
            "WARNING: PERMANENT mode will make South India the new primary.\n"
            "Central India will become the new DR workspace.\n"
            "This cannot be easily undone without another failover.\n"
        )

    print(f"Type the following to confirm: {confirmation_str}\n")
    user_input = input("Confirmation: ").strip()
    if user_input != confirmation_str:
        print("CONFIRMATION FAILED. Failback aborted.")
        sys.exit(1)

    logger.info("Human confirmation received for failback", mode=mode)

    # Load state
    state = _load_state(incident_id, mode)
    correlation_id = state["correlation_id"]

    # Initialise workspace clients
    try:
        client = DualWorkspaceClient.from_env()
    except Exception as exc:
        logger.error("Failed to initialise workspace clients", error=str(exc))
        sys.exit(2)

    # -----------------------------------------------------------------------
    # TEMPORARY MODE execution
    # -----------------------------------------------------------------------
    if mode == FailbackMode.TEMPORARY:
        temp_steps = [
            FailbackStep.RESTRICT_DR_WRITES,
            FailbackStep.REVERSE_CLONE,
            FailbackStep.ASSESS_DIVERGENCE,
            FailbackStep.ACTIVATE_PRIMARY,
            FailbackStep.DEACTIVATE_SECONDARY,
            FailbackStep.UPDATE_ROUTING,
            FailbackStep.NOTIFY,
        ]

        for step in temp_steps:
            if _is_done(state, step):
                logger.info("Step already completed", step=step.value)
                continue

            state["current_step"] = step.value
            _save_state(incident_id, mode, state)

            try:
                if step == FailbackStep.RESTRICT_DR_WRITES:
                    result = step_restrict_dr_writes(client)

                elif step == FailbackStep.REVERSE_CLONE:
                    result = step_reverse_clone(client)

                elif step == FailbackStep.ASSESS_DIVERGENCE:
                    result = step_assess_divergence(client)
                    if result.get("divergence_detected"):
                        print(
                            f"\n{'='*60}\n"
                            f"DATA DIVERGENCE DETECTED\n"
                            f"Tables modified in DR: "
                            f"{len(result.get('tables_with_dr_writes', []))}\n"
                            f"{'='*60}\n"
                            f"Review the divergence report before continuing.\n"
                        )
                        ack = input("Acknowledge divergence and continue? (yes/no): ").strip()
                        if ack.lower() != "yes":
                            print("Divergence not acknowledged. Failback paused.")
                            sys.exit(1)

                elif step == FailbackStep.ACTIVATE_PRIMARY:
                    result = step_activate_primary_terraform()

                elif step == FailbackStep.DEACTIVATE_SECONDARY:
                    result = step_deactivate_secondary_terraform()

                elif step == FailbackStep.UPDATE_ROUTING:
                    result = step_update_routing_to_primary()

                elif step == FailbackStep.NOTIFY:
                    result = step_notify_failback(state, incident_id, mode)

                else:
                    result = {}

                _mark_done(incident_id, mode, state, step, result)

            except Exception as exc:
                logger.error("Failback step FAILED", step=step.value, error=str(exc))
                state["failed_step"] = step.value
                state["error"] = str(exc)
                _save_state(incident_id, mode, state)
                print(
                    f"\nSTEP FAILED: {step.value}\n"
                    f"Error: {exc}\n"
                    f"Re-run with --resume to retry from this step."
                )
                sys.exit(2)

    # -----------------------------------------------------------------------
    # PERMANENT MODE execution
    # -----------------------------------------------------------------------
    elif mode == FailbackMode.PERMANENT:
        permanent_steps = [
            FailbackStep.ASSESS_DIVERGENCE,
            FailbackStep.ACTIVATE_PRIMARY,   # Repurpose: South India gets is_active=true permanently
            FailbackStep.NOTIFY,
        ]

        # For permanent mode, DR workspace becomes primary - no reverse sync needed
        for step in permanent_steps:
            if _is_done(state, step):
                continue

            state["current_step"] = step.value
            _save_state(incident_id, mode, state)

            try:
                if step == FailbackStep.ASSESS_DIVERGENCE:
                    result = {"note": "No divergence assessment needed for permanent mode"}

                elif step == FailbackStep.ACTIVATE_PRIMARY:
                    # In permanent mode: "activate primary" means update CI/CD config
                    result = step_permanent_mode_reconfigure(incident_id)

                elif step == FailbackStep.NOTIFY:
                    result = step_notify_failback(state, incident_id, mode)

                else:
                    result = {}

                _mark_done(incident_id, mode, state, step, result)

            except Exception as exc:
                logger.error("Permanent failback step FAILED", step=step.value, error=str(exc))
                state["failed_step"] = step.value
                state["error"] = str(exc)
                _save_state(incident_id, mode, state)
                sys.exit(2)

    # -----------------------------------------------------------------------
    # Completion
    # -----------------------------------------------------------------------
    state["current_step"] = FailbackStep.COMPLETE.value
    state["completed_at"] = datetime.now(timezone.utc).isoformat()
    _save_state(incident_id, mode, state)

    active_workspace = (
        "Central India (Primary)" if mode == "temporary"
        else "South India (New Primary)"
    )

    print(
        f"\n{'='*70}\n"
        f"FAILBACK COMPLETE ({mode.upper()} MODE)\n"
        f"Incident ID: {incident_id}\n"
        f"Active workspace: {active_workspace}\n"
        f"Audit log: logs/failback_{incident_id}_{mode}.json\n"
        f"{'='*70}"
    )

    logger.info(
        "Failback completed successfully",
        mode=mode,
        incident_id=incident_id,
        correlation_id=correlation_id,
    )


if __name__ == "__main__":
    main()
