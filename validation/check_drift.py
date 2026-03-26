"""
Configuration drift detection for the DR secondary workspace.

Runs terraform plan against secondary workspace and alerts if any
unexpected resource changes are detected.

Posts 'dr_config_drift_count' metric to Azure Monitor.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from uc_sync.utils.logger import get_logger, initialize_logging

logger = get_logger("check_drift")

SECONDARY_TF_DIR = Path(__file__).parent.parent / "terraform" / "environments" / "secondary"


@dataclass
class DriftedResource:
    """Represents a Terraform resource with unexpected changes."""
    address: str
    change_type: str  # 'create' | 'update' | 'delete' | 'replace'
    before: Optional[dict] = None
    after: Optional[dict] = None
    reason: str = ""


@dataclass
class DriftReport:
    """Result of a drift check."""
    total_changes: int = 0
    drift_count: int = 0  # Changes that should not exist (unexpected drift)
    drifted_resources: List[DriftedResource] = field(default_factory=list)
    planned_creates: int = 0
    planned_updates: int = 0
    planned_deletes: int = 0
    terraform_error: Optional[str] = None
    success: bool = False

    def to_dict(self) -> dict:
        return {
            "total_changes": self.total_changes,
            "drift_count": self.drift_count,
            "planned_creates": self.planned_creates,
            "planned_updates": self.planned_updates,
            "planned_deletes": self.planned_deletes,
            "drifted_resources": [
                {
                    "address": r.address,
                    "change_type": r.change_type,
                    "reason": r.reason,
                }
                for r in self.drifted_resources
            ],
            "terraform_error": self.terraform_error,
            "success": self.success,
        }


def _post_azure_monitor_metric(
    metric_name: str,
    value: float,
    dimensions: Optional[Dict[str, str]] = None,
) -> None:
    """
    Post a custom metric to Azure Monitor Log Analytics.

    Args:
        metric_name: Metric name (e.g., 'dr_config_drift_count').
        value: Metric value.
        dimensions: Optional dimension key-value pairs.
    """
    try:
        from azure.monitor.ingestion import LogsIngestionClient
        from azure.identity import ClientSecretCredential

        dce_endpoint = os.getenv("LOG_ANALYTICS_DCE_ENDPOINT", "")
        dcr_id = os.getenv("LOG_ANALYTICS_DCR_ID", "")
        stream_name = os.getenv("LOG_ANALYTICS_METRICS_STREAM", "Custom-DRMetrics_CL")

        if not (dce_endpoint and dcr_id):
            logger.debug("Azure Monitor not configured, skipping metric post")
            return

        credential = ClientSecretCredential(
            tenant_id=os.environ["PRIMARY_TENANT_ID"],
            client_id=os.environ["PRIMARY_SP_CLIENT_ID"],
            client_secret=os.environ["PRIMARY_SP_CLIENT_SECRET"],
        )
        client = LogsIngestionClient(endpoint=dce_endpoint, credential=credential)

        from datetime import datetime, timezone
        body = [{
            "TimeGenerated": datetime.now(timezone.utc).isoformat(),
            "MetricName": metric_name,
            "Value": value,
            **(dimensions or {}),
        }]

        client.upload(rule_id=dcr_id, stream_name=stream_name, logs=body)
        logger.info("Posted metric to Azure Monitor", metric=metric_name, value=value)

    except Exception as exc:
        logger.warning("Failed to post Azure Monitor metric", error=str(exc))


def _run_terraform_plan(tf_dir: Path, tfvars_file: str = "southindia.tfvars") -> Tuple[int, str]:
    """
    Execute 'terraform plan -json' and return exit code + output.

    Args:
        tf_dir: Terraform working directory.
        tfvars_file: Tfvars file to use.

    Returns:
        Tuple of (exit_code, json_output).
    """
    plan_file = tf_dir / "drift_check.tfplan"

    # terraform plan with JSON output
    cmd = [
        "terraform",
        "-chdir", str(tf_dir),
        "plan",
        "-detailed-exitcode",  # 0=no changes, 1=error, 2=changes
        f"-var-file={tfvars_file}",
        f"-out={plan_file}",
    ]

    logger.info("Running terraform plan for drift check", tf_dir=str(tf_dir))

    try:
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=300,  # 5 minute timeout
            env={
                **os.environ,
                "TF_LOG": "ERROR",  # Suppress verbose TF logging
            },
        )
    except subprocess.TimeoutExpired:
        return 1, '{"error": "terraform plan timed out after 300 seconds"}'
    except FileNotFoundError:
        return 1, '{"error": "terraform binary not found in PATH"}'

    if result.returncode == 0:
        # No changes
        return 0, '{"no_changes": true}'
    elif result.returncode == 2:
        # There are changes - get JSON plan
        show_cmd = [
            "terraform",
            "-chdir", str(tf_dir),
            "show",
            "-json",
            str(plan_file),
        ]
        show_result = subprocess.run(
            show_cmd,
            capture_output=True,
            text=True,
            timeout=60,
        )
        # Clean up plan file
        try:
            plan_file.unlink(missing_ok=True)
        except Exception:
            pass
        return 2, show_result.stdout
    else:
        return 1, json.dumps({"error": result.stderr[:2000]})


def _parse_terraform_plan_json(plan_json: str) -> List[DriftedResource]:
    """
    Parse terraform plan JSON output and extract resource changes.

    Args:
        plan_json: JSON string from 'terraform show -json'.

    Returns:
        List of DriftedResource objects.
    """
    drifted: List[DriftedResource] = []

    try:
        plan = json.loads(plan_json)
    except json.JSONDecodeError as exc:
        logger.error("Failed to parse terraform plan JSON", error=str(exc))
        return drifted

    resource_changes = plan.get("resource_changes", [])

    for change in resource_changes:
        actions = change.get("change", {}).get("actions", [])

        # Skip no-op changes
        if actions == ["no-op"] or not actions:
            continue

        # Determine change type
        if "create" in actions and "delete" in actions:
            change_type = "replace"
        elif actions == ["create"]:
            change_type = "create"
        elif actions == ["delete"]:
            change_type = "delete"
        elif actions == ["update"]:
            change_type = "update"
        else:
            change_type = "+".join(actions)

        drifted.append(DriftedResource(
            address=change.get("address", "unknown"),
            change_type=change_type,
            before=change.get("change", {}).get("before"),
            after=change.get("change", {}).get("after"),
            reason=f"Terraform detected {change_type} action",
        ))

    return drifted


def check_drift(
    tf_dir: Optional[Path] = None,
    tfvars_file: str = "southindia.tfvars",
    post_metrics: bool = True,
) -> DriftReport:
    """
    Run configuration drift check against secondary workspace.

    Args:
        tf_dir: Terraform directory path (defaults to environments/secondary).
        tfvars_file: Terraform vars file name.
        post_metrics: Whether to post metrics to Azure Monitor.

    Returns:
        DriftReport with detected changes.
    """
    working_dir = tf_dir or SECONDARY_TF_DIR
    report = DriftReport()

    logger.info("Starting drift check", tf_dir=str(working_dir))

    exit_code, output = _run_terraform_plan(working_dir, tfvars_file)

    if exit_code == 1:
        # Terraform error
        try:
            error_data = json.loads(output)
            report.terraform_error = error_data.get("error", output[:500])
        except Exception:
            report.terraform_error = output[:500]

        logger.error("Terraform plan failed", error=report.terraform_error)
        report.success = False

        if post_metrics:
            _post_azure_monitor_metric(
                "dr_config_drift_error",
                1,
                {"region": "southindia", "check_type": "terraform_error"},
            )
        return report

    if exit_code == 0:
        # No changes - clean state
        logger.info("No configuration drift detected")
        report.success = True
        report.drift_count = 0

        if post_metrics:
            _post_azure_monitor_metric(
                "dr_config_drift_count",
                0,
                {"region": "southindia"},
            )
        return report

    # exit_code == 2: Changes detected
    drifted_resources = _parse_terraform_plan_json(output)

    report.drifted_resources = drifted_resources
    report.drift_count = len(drifted_resources)
    report.total_changes = len(drifted_resources)
    report.planned_creates = sum(1 for r in drifted_resources if r.change_type == "create")
    report.planned_updates = sum(1 for r in drifted_resources if r.change_type == "update")
    report.planned_deletes = sum(1 for r in drifted_resources if r.change_type == "delete")
    report.success = True  # Plan ran successfully even if drift found

    if drifted_resources:
        logger.warning(
            "Configuration drift detected",
            drift_count=report.drift_count,
            creates=report.planned_creates,
            updates=report.planned_updates,
            deletes=report.planned_deletes,
            resources=[r.address for r in drifted_resources[:5]],
        )
    else:
        logger.info("No configuration drift detected")

    if post_metrics:
        _post_azure_monitor_metric(
            "dr_config_drift_count",
            float(report.drift_count),
            {"region": "southindia"},
        )

    return report


if __name__ == "__main__":
    initialize_logging()

    report = check_drift()
    print(json.dumps(report.to_dict(), indent=2))

    if report.terraform_error:
        sys.exit(2)
    elif report.drift_count > 0:
        print(f"\nDRIFT DETECTED: {report.drift_count} resources have unexpected changes!")
        sys.exit(1)
    else:
        print("\nNo drift detected.")
        sys.exit(0)
