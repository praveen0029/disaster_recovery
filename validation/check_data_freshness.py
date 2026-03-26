"""
Data freshness check for DR secondary workspace.

Queries _dr_control.clone_log to compute data age per table.
Classifies staleness into tiers and posts metrics to Azure Monitor.
"""

from __future__ import annotations

import json
import os
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Dict, List, Optional

from databricks.sdk import WorkspaceClient

from uc_sync.utils.logger import get_logger, initialize_logging
from uc_sync.utils.workspace_client import WorkspaceConfig

logger = get_logger("check_data_freshness")

CLONE_LOG_TABLE = "_dr_control.default.clone_log"


class StalenessLevel(str, Enum):
    FRESH = "FRESH"
    INFO = "INFO"       # > 24 hours (analytical/reporting)
    WARNING = "WARNING" # > 4 hours (important pipelines)
    CRITICAL = "CRITICAL"  # > 2 hours (revenue-impacting)


@dataclass
class TableFreshnessResult:
    table_fqn: str
    last_clone_ts: Optional[datetime]
    age_minutes: float
    staleness_level: StalenessLevel
    rows_cloned: int = 0

    def to_dict(self) -> dict:
        return {
            "table_fqn": self.table_fqn,
            "last_clone_ts": self.last_clone_ts.isoformat() if self.last_clone_ts else None,
            "age_minutes": round(self.age_minutes, 1),
            "staleness_level": self.staleness_level.value,
            "rows_cloned": self.rows_cloned,
        }


@dataclass
class FreshnessReport:
    """Result of data freshness check."""
    system_rpo_minutes: float = 0.0
    total_tables: int = 0
    fresh_count: int = 0
    info_count: int = 0
    warning_count: int = 0
    critical_count: int = 0
    never_cloned_count: int = 0
    rpo_violated: bool = False
    rpo_threshold_hours: float = 1.0
    table_results: List[TableFreshnessResult] = field(default_factory=list)
    error: Optional[str] = None

    @property
    def success(self) -> bool:
        return self.error is None

    @property
    def overall_status(self) -> str:
        if self.critical_count > 0 or self.rpo_violated:
            return "CRITICAL"
        elif self.warning_count > 0:
            return "WARNING"
        elif self.never_cloned_count > 0:
            return "WARNING"
        return "HEALTHY"

    def to_dict(self) -> dict:
        return {
            "system_rpo_minutes": round(self.system_rpo_minutes, 1),
            "rpo_violated": self.rpo_violated,
            "rpo_threshold_hours": self.rpo_threshold_hours,
            "total_tables": self.total_tables,
            "fresh_count": self.fresh_count,
            "info_count": self.info_count,
            "warning_count": self.warning_count,
            "critical_count": self.critical_count,
            "never_cloned_count": self.never_cloned_count,
            "overall_status": self.overall_status,
            "success": self.success,
        }


def _classify_staleness(age_minutes: float) -> StalenessLevel:
    """
    Classify table staleness into tiered levels.

    Thresholds:
        CRITICAL: age > 2 hours (120 minutes) - revenue-impacting pipelines
        WARNING:  age > 4 hours (240 minutes) - important but not critical
        INFO:     age > 24 hours (1440 minutes) - analytical/reporting
        FRESH:    within thresholds
    """
    if age_minutes > 1440:  # > 24 hours
        return StalenessLevel.INFO
    elif age_minutes > 240:  # > 4 hours
        return StalenessLevel.WARNING
    elif age_minutes > 120:  # > 2 hours
        return StalenessLevel.CRITICAL
    return StalenessLevel.FRESH


def _post_freshness_metrics(report: FreshnessReport) -> None:
    """Post freshness metrics to Azure Monitor."""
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
        ts = datetime.now(timezone.utc).isoformat()

        body = [
            {
                "TimeGenerated": ts,
                "MetricName": "dr_system_rpo_minutes",
                "Value": report.system_rpo_minutes,
                "Region": "southindia",
            },
            {
                "TimeGenerated": ts,
                "MetricName": "dr_critical_stale_tables",
                "Value": float(report.critical_count),
                "Region": "southindia",
            },
            {
                "TimeGenerated": ts,
                "MetricName": "dr_warning_stale_tables",
                "Value": float(report.warning_count),
                "Region": "southindia",
            },
        ]

        client.upload(rule_id=dcr_id, stream_name=stream_name, logs=body)
        logger.info("Posted freshness metrics to Azure Monitor")

    except Exception as exc:
        logger.warning("Failed to post freshness metrics", error=str(exc))


def check_data_freshness(
    secondary_ws: Optional[WorkspaceClient] = None,
    rpo_threshold_hours: Optional[float] = None,
    post_metrics: bool = True,
) -> FreshnessReport:
    """
    Check data freshness in the secondary workspace by querying clone_log.

    Args:
        secondary_ws: Secondary workspace client (created from env if not provided).
        rpo_threshold_hours: RPO threshold in hours (from env if not provided).
        post_metrics: Whether to post metrics to Azure Monitor.

    Returns:
        FreshnessReport with per-table staleness information.
    """
    report = FreshnessReport()

    rpo_hours = rpo_threshold_hours or float(os.getenv("RPO_THRESHOLD_HOURS", "1"))
    report.rpo_threshold_hours = rpo_hours
    rpo_threshold_minutes = rpo_hours * 60

    logger.info("Starting data freshness check", rpo_threshold_hours=rpo_hours)

    # Create workspace client if not provided
    if secondary_ws is None:
        try:
            config = WorkspaceConfig.from_env_secondary()
            from uc_sync.utils.workspace_client import DualWorkspaceClient
            client = DualWorkspaceClient.from_env()
            secondary_ws = client.secondary
        except Exception as exc:
            report.error = f"Failed to connect to secondary workspace: {exc}"
            logger.error(report.error)
            return report

    # Query clone_log
    try:
        warehouse_id = _get_warehouse_id(secondary_ws)
    except RuntimeError as exc:
        report.error = str(exc)
        logger.error("No SQL warehouse available", error=str(exc))
        return report

    try:
        result = secondary_ws.statement_execution.execute_statement(
            warehouse_id=warehouse_id,
            statement=f"""
            SELECT
                table_fqn,
                MAX(last_clone_ts) AS last_clone_ts,
                TIMESTAMPDIFF(MINUTE, MAX(last_clone_ts), CURRENT_TIMESTAMP()) AS age_minutes,
                SUM(rows_cloned) AS total_rows_cloned
            FROM {CLONE_LOG_TABLE}
            WHERE status = 'success'
            GROUP BY table_fqn
            ORDER BY age_minutes DESC
            """,
        )
        rows = result.result.data_array if result.result else []
    except Exception as exc:
        report.error = f"Failed to query clone_log: {exc}"
        logger.error(report.error)
        return report

    # Compute system RPO (max age across CRITICAL tier tables)
    critical_ages: List[float] = []

    for row in rows:
        table_fqn = str(row[0]) if row[0] else "unknown"
        last_clone_ts_str = str(row[1]) if row[1] else None
        age_minutes = float(row[2]) if row[2] is not None else float("inf")
        rows_cloned = int(row[3]) if row[3] else 0

        last_clone_ts: Optional[datetime] = None
        if last_clone_ts_str:
            try:
                last_clone_ts = datetime.fromisoformat(
                    last_clone_ts_str.replace("Z", "+00:00")
                )
            except Exception:
                pass

        staleness = _classify_staleness(age_minutes)

        table_result = TableFreshnessResult(
            table_fqn=table_fqn,
            last_clone_ts=last_clone_ts,
            age_minutes=age_minutes,
            staleness_level=staleness,
            rows_cloned=rows_cloned,
        )

        report.table_results.append(table_result)
        report.total_tables += 1

        if staleness == StalenessLevel.FRESH:
            report.fresh_count += 1
        elif staleness == StalenessLevel.INFO:
            report.info_count += 1
        elif staleness == StalenessLevel.WARNING:
            report.warning_count += 1
        elif staleness == StalenessLevel.CRITICAL:
            report.critical_count += 1
            critical_ages.append(age_minutes)

    # System RPO = max age across CRITICAL tier tables
    if critical_ages:
        report.system_rpo_minutes = max(critical_ages)
    elif report.table_results:
        report.system_rpo_minutes = max(t.age_minutes for t in report.table_results)

    report.rpo_violated = report.system_rpo_minutes > rpo_threshold_minutes

    if report.rpo_violated:
        logger.warning(
            "RPO VIOLATION",
            system_rpo_minutes=report.system_rpo_minutes,
            threshold_minutes=rpo_threshold_minutes,
            critical_tables=report.critical_count,
        )
    else:
        logger.info(
            "Data freshness check complete",
            system_rpo_minutes=report.system_rpo_minutes,
            **report.to_dict(),
        )

    if post_metrics:
        _post_freshness_metrics(report)

    return report


def _get_warehouse_id(ws: WorkspaceClient) -> str:
    """Get first available SQL warehouse ID."""
    warehouses = list(ws.warehouses.list())
    if not warehouses:
        raise RuntimeError("No SQL warehouses available in secondary workspace")
    return warehouses[0].id  # type: ignore[return-value]


if __name__ == "__main__":
    initialize_logging()

    report = check_data_freshness()
    print(json.dumps(report.to_dict(), indent=2))

    if report.rpo_violated or report.critical_count > 0:
        print(f"\nCRITICAL: RPO violated! System RPO = {report.system_rpo_minutes:.1f} min")
        sys.exit(2)
    elif report.warning_count > 0:
        print(f"\nWARNING: {report.warning_count} tables exceed warning threshold")
        sys.exit(1)
    else:
        print(f"\nData freshness: {report.overall_status}")
        sys.exit(0)
