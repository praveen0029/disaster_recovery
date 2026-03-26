"""
Orchestrates all DR validation checks and produces an aggregate health report.

Runs:
  1. check_drift       - Terraform config drift
  2. check_data_freshness - RPO and data staleness
  3. check_permissions    - UC grant compliance

Writes report to logs/validation_{timestamp}.json
Posts aggregate health to Azure Monitor Log Analytics
Exit codes: 0=healthy, 1=degraded (warnings), 2=critical
"""

from __future__ import annotations

import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

from uc_sync.utils.logger import get_logger, initialize_logging, new_correlation_id

logger = get_logger("run_validation_suite")

LOGS_DIR = Path("logs")
LOGS_DIR.mkdir(parents=True, exist_ok=True)


def _post_health_score(
    score: float,
    status: str,
    correlation_id: str,
) -> None:
    """Post aggregate health score to Azure Monitor."""
    try:
        from azure.monitor.ingestion import LogsIngestionClient
        from azure.identity import ClientSecretCredential

        dce_endpoint = os.getenv("LOG_ANALYTICS_DCE_ENDPOINT", "")
        dcr_id = os.getenv("LOG_ANALYTICS_DCR_ID", "")

        if not (dce_endpoint and dcr_id):
            return

        credential = ClientSecretCredential(
            tenant_id=os.environ["PRIMARY_TENANT_ID"],
            client_id=os.environ["PRIMARY_SP_CLIENT_ID"],
            client_secret=os.environ["PRIMARY_SP_CLIENT_SECRET"],
        )
        client = LogsIngestionClient(endpoint=dce_endpoint, credential=credential)
        stream_name = os.getenv("LOG_ANALYTICS_METRICS_STREAM", "Custom-DRMetrics_CL")

        body = [{
            "TimeGenerated": datetime.now(timezone.utc).isoformat(),
            "MetricName": "dr_health_score",
            "Value": score,
            "Status": status,
            "CorrelationId": correlation_id,
            "Region": "southindia",
        }]

        client.upload(rule_id=dcr_id, stream_name=stream_name, logs=body)
        logger.info("Posted health score to Azure Monitor", score=score, status=status)

    except Exception as exc:
        logger.warning("Failed to post health score", error=str(exc))


def run_validation_suite(
    run_drift_check: bool = True,
    run_freshness_check: bool = True,
    run_permissions_check: bool = True,
    correlation_id: Optional[str] = None,
) -> int:
    """
    Execute all validation checks and generate aggregate health report.

    Args:
        run_drift_check: Whether to run Terraform drift check.
        run_freshness_check: Whether to run data freshness check.
        run_permissions_check: Whether to run permissions check.
        correlation_id: Optional correlation ID.

    Returns:
        Exit code: 0=healthy, 1=degraded, 2=critical.
    """
    initialize_logging()
    cid = correlation_id or new_correlation_id()

    logger.info(
        "Starting DR validation suite",
        correlation_id=cid,
        drift_check=run_drift_check,
        freshness_check=run_freshness_check,
        permissions_check=run_permissions_check,
    )

    suite_start = time.time()
    check_results: Dict[str, Any] = {}
    critical_issues: list = []
    warning_issues: list = []

    # -------------------------------------------------------------------
    # 1. Terraform Config Drift
    # -------------------------------------------------------------------
    if run_drift_check:
        try:
            from validation.check_drift import check_drift
            t0 = time.time()
            drift_report = check_drift(post_metrics=True)
            check_results["drift"] = {
                **drift_report.to_dict(),
                "duration_seconds": round(time.time() - t0, 2),
            }

            if drift_report.terraform_error:
                warning_issues.append(
                    f"Terraform error during drift check: {drift_report.terraform_error[:200]}"
                )
            elif drift_report.drift_count > 0:
                warning_issues.append(
                    f"Config drift: {drift_report.drift_count} unexpected resource changes"
                )

        except Exception as exc:
            msg = f"Drift check failed with exception: {exc}"
            logger.error(msg)
            check_results["drift"] = {"error": msg, "success": False}
            warning_issues.append(msg)

    # -------------------------------------------------------------------
    # 2. Data Freshness
    # -------------------------------------------------------------------
    if run_freshness_check:
        try:
            from validation.check_data_freshness import check_data_freshness
            t0 = time.time()
            freshness_report = check_data_freshness(post_metrics=True)
            check_results["freshness"] = {
                **freshness_report.to_dict(),
                "duration_seconds": round(time.time() - t0, 2),
            }

            if freshness_report.rpo_violated:
                critical_issues.append(
                    f"RPO VIOLATED: system RPO = {freshness_report.system_rpo_minutes:.1f} min"
                )
            elif freshness_report.critical_count > 0:
                critical_issues.append(
                    f"{freshness_report.critical_count} tables in CRITICAL staleness tier"
                )
            elif freshness_report.warning_count > 0:
                warning_issues.append(
                    f"{freshness_report.warning_count} tables in WARNING staleness tier"
                )

        except Exception as exc:
            msg = f"Data freshness check failed: {exc}"
            logger.error(msg)
            check_results["freshness"] = {"error": msg, "success": False}
            warning_issues.append(msg)

    # -------------------------------------------------------------------
    # 3. Permissions
    # -------------------------------------------------------------------
    if run_permissions_check:
        try:
            from validation.check_permissions import check_permissions
            t0 = time.time()
            perms_report = check_permissions()
            check_results["permissions"] = {
                **perms_report.to_dict(),
                "duration_seconds": round(time.time() - t0, 2),
            }

            if not perms_report.compliant:
                warning_issues.append(
                    f"Permissions non-compliant: {len(perms_report.discrepancies)} discrepancies"
                )

        except Exception as exc:
            msg = f"Permissions check failed: {exc}"
            logger.error(msg)
            check_results["permissions"] = {"error": msg, "success": False}
            warning_issues.append(msg)

    # -------------------------------------------------------------------
    # Compute health score (0-100)
    # -------------------------------------------------------------------
    checks_run = len(check_results)
    checks_passed = sum(
        1 for v in check_results.values()
        if isinstance(v, dict) and v.get("success", True)
    )
    health_score = (checks_passed / checks_run * 100) if checks_run > 0 else 0.0

    # Deduct for issues
    health_score -= len(critical_issues) * 25
    health_score -= len(warning_issues) * 10
    health_score = max(0.0, min(100.0, health_score))

    if critical_issues:
        overall_status = "CRITICAL"
        exit_code = 2
    elif warning_issues:
        overall_status = "DEGRADED"
        exit_code = 1
    else:
        overall_status = "HEALTHY"
        exit_code = 0

    # -------------------------------------------------------------------
    # Write final report
    # -------------------------------------------------------------------
    total_duration = time.time() - suite_start
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    report_path = LOGS_DIR / f"validation_{timestamp}.json"

    final_report = {
        "correlation_id": cid,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "overall_status": overall_status,
        "health_score": round(health_score, 1),
        "exit_code": exit_code,
        "duration_seconds": round(total_duration, 2),
        "critical_issues": critical_issues,
        "warning_issues": warning_issues,
        "checks": check_results,
    }

    try:
        with open(report_path, "w") as f:
            json.dump(final_report, f, indent=2)
        logger.info("Validation report written", path=str(report_path))
    except Exception as exc:
        logger.warning("Failed to write validation report", error=str(exc))

    # Post to Azure Monitor
    _post_health_score(health_score, overall_status, cid)

    # Log summary
    logger.info(
        "Validation suite complete",
        correlation_id=cid,
        status=overall_status,
        health_score=health_score,
        critical_issues=len(critical_issues),
        warning_issues=len(warning_issues),
        duration_seconds=round(total_duration, 2),
    )

    if critical_issues:
        for issue in critical_issues:
            logger.error(f"CRITICAL: {issue}")
    if warning_issues:
        for issue in warning_issues:
            logger.warning(f"WARNING: {issue}")

    return exit_code


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Run DR validation suite")
    parser.add_argument("--skip-drift", action="store_true", help="Skip Terraform drift check")
    parser.add_argument("--skip-freshness", action="store_true", help="Skip data freshness check")
    parser.add_argument("--skip-permissions", action="store_true", help="Skip permissions check")
    args = parser.parse_args()

    exit_code = run_validation_suite(
        run_drift_check=not args.skip_drift,
        run_freshness_check=not args.skip_freshness,
        run_permissions_check=not args.skip_permissions,
    )
    sys.exit(exit_code)
