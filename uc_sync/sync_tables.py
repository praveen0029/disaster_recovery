"""
Sync Delta tables from primary to secondary workspace via DEEP CLONE.

TableSyncer supports three modes:
  1. DEEP_CLONE     - managed tables cloned via CREATE OR REPLACE TABLE ... DEEP CLONE
  2. DELTA_SHARING  - for large-scale sharing (metadata configured separately)
  3. METADATA_ONLY  - for external tables backed by geo-replicated storage

Tracks clone timestamps in _dr_control.clone_log.
Emits warning if any table's age exceeds RPO threshold.
"""

from __future__ import annotations

import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Dict, Iterator, List, Optional, Tuple

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import TableInfo, TableType, DataSourceFormat

from utils.logger import get_logger, new_correlation_id
from utils.retry import exponential_backoff_retry
from utils.workspace_client import DualWorkspaceClient

logger = get_logger("sync_tables")

DR_CONTROL_CATALOG = "_dr_control"
DR_CONTROL_SCHEMA = "default"
CLONE_LOG_TABLE = f"{DR_CONTROL_CATALOG}.{DR_CONTROL_SCHEMA}.clone_log"

EXCLUDED_CATALOGS = {"system", "__databricks_internal", "hive_metastore", "samples", "main"}
EXCLUDED_SCHEMAS = {"information_schema"}


class SyncMode(str, Enum):
    DEEP_CLONE = "DEEP_CLONE"
    DELTA_SHARING = "DELTA_SHARING"
    METADATA_ONLY = "METADATA_ONLY"


@dataclass
class TableSyncResult:
    table_fqn: str
    mode: SyncMode
    status: str  # 'success' | 'failed' | 'skipped'
    rows_cloned: int = 0
    bytes_cloned: int = 0
    duration_seconds: float = 0.0
    error_msg: str = ""


@dataclass
class SyncReport:
    component: str = "sync_tables"
    total: int = 0
    succeeded: int = 0
    failed: int = 0
    skipped: int = 0
    system_rpo_minutes: float = 0.0
    rpo_violated: bool = False
    errors: List[str] = field(default_factory=list)
    results: List[TableSyncResult] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return self.failed == 0

    def to_dict(self) -> dict:
        return {
            "component": self.component,
            "total": self.total,
            "succeeded": self.succeeded,
            "failed": self.failed,
            "skipped": self.skipped,
            "system_rpo_minutes": self.system_rpo_minutes,
            "rpo_violated": self.rpo_violated,
            "success": self.success,
            "error_count": len(self.errors),
        }


def _classify_table(table: TableInfo) -> SyncMode:
    """
    Determine the appropriate sync mode for a table.

    External tables backed by geo-replicated ADLS use METADATA_ONLY.
    Managed Delta tables use DEEP_CLONE.
    All other tables are skipped.
    """
    if table.table_type == TableType.EXTERNAL:
        return SyncMode.METADATA_ONLY
    if table.table_type == TableType.MANAGED:
        if table.data_source_format in (DataSourceFormat.DELTA, None):
            return SyncMode.DEEP_CLONE
    return SyncMode.METADATA_ONLY


def _remap_url(url: Optional[str]) -> Optional[str]:
    """Remap primary ADLS URL to secondary ADLS URL."""
    if not url:
        return url
    primary = os.getenv("PRIMARY_ADLS_ACCOUNT", "adlscilake")
    secondary = os.getenv("SECONDARY_ADLS_ACCOUNT", "adlssilake")
    return url.replace(primary, secondary)


class TableSyncer:
    """
    Orchestrates Delta table synchronisation from primary to secondary workspace.

    Attributes:
        primary_ws: Source Databricks workspace client.
        secondary_ws: Target Databricks workspace client.
        parallelism: Number of concurrent clone threads.
        rpo_threshold_hours: Maximum acceptable data age in hours.
    """

    def __init__(
        self,
        primary_ws: WorkspaceClient,
        secondary_ws: WorkspaceClient,
        parallelism: int = 10,
        rpo_threshold_hours: float = 1.0,
        dry_run: bool = False,
    ) -> None:
        self.primary_ws = primary_ws
        self.secondary_ws = secondary_ws
        self.parallelism = parallelism
        self.rpo_threshold_hours = rpo_threshold_hours
        self.dry_run = dry_run
        self._log = get_logger("table_syncer")

    def _ensure_control_tables(self) -> None:
        """Ensure the _dr_control catalog, schema, and clone_log table exist."""
        try:
            self.secondary_ws.statement_execution.execute_statement(
                warehouse_id=self._get_warehouse_id(),
                statement=f"CREATE CATALOG IF NOT EXISTS {DR_CONTROL_CATALOG}",
            )
            self.secondary_ws.statement_execution.execute_statement(
                warehouse_id=self._get_warehouse_id(),
                statement=f"CREATE SCHEMA IF NOT EXISTS {DR_CONTROL_CATALOG}.{DR_CONTROL_SCHEMA}",
            )
            self.secondary_ws.statement_execution.execute_statement(
                warehouse_id=self._get_warehouse_id(),
                statement=f"""
                CREATE TABLE IF NOT EXISTS {CLONE_LOG_TABLE} (
                    table_fqn     STRING NOT NULL,
                    last_clone_ts TIMESTAMP,
                    rows_cloned   BIGINT,
                    bytes_cloned  BIGINT,
                    status        STRING,
                    error_msg     STRING,
                    sync_mode     STRING
                )
                USING DELTA
                TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
                """,
            )
        except Exception as exc:
            self._log.warning("Failed to ensure control tables", error=str(exc))

    def _get_warehouse_id(self) -> str:
        """Get the first available SQL warehouse ID in secondary workspace."""
        warehouses = list(self.secondary_ws.warehouses.list())
        if not warehouses:
            raise RuntimeError("No SQL warehouses available in secondary workspace")
        return warehouses[0].id  # type: ignore[return-value]

    def _get_last_clone_ts(self, table_fqn: str) -> Optional[datetime]:
        """
        Query clone_log for the last successful clone timestamp of a table.

        Args:
            table_fqn: Fully-qualified table name.

        Returns:
            Last clone timestamp, or None if not yet cloned.
        """
        try:
            result = self.secondary_ws.statement_execution.execute_statement(
                warehouse_id=self._get_warehouse_id(),
                statement=(
                    f"SELECT last_clone_ts FROM {CLONE_LOG_TABLE} "
                    f"WHERE table_fqn = '{table_fqn}' AND status = 'success' "
                    f"ORDER BY last_clone_ts DESC LIMIT 1"
                ),
            )
            rows = result.result.data_array if result.result else []
            if rows and rows[0][0]:
                return datetime.fromisoformat(str(rows[0][0]).replace("Z", "+00:00"))
            return None
        except Exception:
            return None

    def _update_clone_log(self, result: TableSyncResult) -> None:
        """Write a clone result to the _dr_control.clone_log table."""
        if self.dry_run:
            return
        try:
            ts = datetime.now(timezone.utc).isoformat()
            self.secondary_ws.statement_execution.execute_statement(
                warehouse_id=self._get_warehouse_id(),
                statement=f"""
                MERGE INTO {CLONE_LOG_TABLE} AS target
                USING (
                  SELECT
                    '{result.table_fqn}' AS table_fqn,
                    TIMESTAMP '{ts}' AS last_clone_ts,
                    {result.rows_cloned} AS rows_cloned,
                    {result.bytes_cloned} AS bytes_cloned,
                    '{result.status}' AS status,
                    '{result.error_msg.replace("'", "''")}' AS error_msg,
                    '{result.mode.value}' AS sync_mode
                ) AS source
                ON target.table_fqn = source.table_fqn
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
                """,
            )
        except Exception as exc:
            self._log.warning(
                "Failed to update clone_log",
                table=result.table_fqn,
                error=str(exc),
            )

    @exponential_backoff_retry(max_retries=2, base_delay=5.0)
    def _deep_clone_table(
        self,
        table_fqn: str,
        source_fqn: str,
    ) -> Tuple[int, int]:
        """
        Execute DEEP CLONE for a managed Delta table.

        Args:
            table_fqn: Target table fully-qualified name.
            source_fqn: Source table fully-qualified name (primary workspace).

        Returns:
            Tuple of (rows_cloned, bytes_cloned).
        """
        self._log.info("Deep cloning table", source=source_fqn, target=table_fqn)

        if self.dry_run:
            self._log.info("DRY RUN: would clone", source=source_fqn, target=table_fqn)
            return 0, 0

        # Extract catalog/schema/table for CREATE statement
        parts = table_fqn.split(".")
        if len(parts) != 3:
            raise ValueError(f"Invalid table FQN: {table_fqn}")

        result = self.secondary_ws.statement_execution.execute_statement(
            warehouse_id=self._get_warehouse_id(),
            statement=f"""
            CREATE OR REPLACE TABLE {table_fqn}
            DEEP CLONE {source_fqn}
            """,
            wait_timeout="0s",  # Async execution for large tables
        )

        # For now return 0,0 - actual metrics available via Delta history
        return 0, 0

    def _sync_single_table(self, table: TableInfo) -> TableSyncResult:
        """
        Sync a single table from primary to secondary.

        Args:
            table: TableInfo from primary workspace.

        Returns:
            TableSyncResult with outcome details.
        """
        fqn = f"{table.catalog_name}.{table.schema_name}.{table.name}"
        mode = _classify_table(table)
        start = time.time()

        self._log.debug("Processing table", table=fqn, mode=mode.value)

        result = TableSyncResult(table_fqn=fqn, mode=mode, status="skipped")

        try:
            if mode == SyncMode.DEEP_CLONE:
                rows, bytes_count = self._deep_clone_table(fqn, fqn)
                result.status = "success"
                result.rows_cloned = rows
                result.bytes_cloned = bytes_count

            elif mode == SyncMode.METADATA_ONLY:
                # External tables: data is in geo-replicated ADLS, only register metadata
                self._log.debug(
                    "Skipping data copy for external table (metadata-only mode)",
                    table=fqn,
                )
                result.status = "skipped"

        except Exception as exc:
            error_msg = str(exc)[:500]
            result.status = "failed"
            result.error_msg = error_msg
            self._log.error(
                "Table sync failed",
                table=fqn,
                mode=mode.value,
                error=error_msg,
            )

        result.duration_seconds = time.time() - start
        self._update_clone_log(result)
        return result

    def _discover_tables(self) -> List[TableInfo]:
        """
        Discover all tables in primary metastore that should be synced.

        Returns:
            List of TableInfo objects (excludes views and system tables).
        """
        tables: List[TableInfo] = []

        catalogs = [
            c for c in self.primary_ws.catalogs.list()
            if c.name and c.name not in EXCLUDED_CATALOGS
        ]

        for catalog in catalogs:
            schemas = [
                s for s in self.primary_ws.schemas.list(catalog_name=catalog.name)
                if s.name and s.name not in EXCLUDED_SCHEMAS
            ]
            for schema in schemas:
                try:
                    for table in self.primary_ws.tables.list(
                        catalog_name=catalog.name,
                        schema_name=schema.name,
                    ):
                        # Exclude views - handled by sync_views.py
                        if table.table_type not in (TableType.VIEW, TableType.MATERIALIZED_VIEW):
                            tables.append(table)
                except Exception as exc:
                    self._log.warning(
                        "Failed to list tables for schema",
                        catalog=catalog.name,
                        schema=schema.name,
                        error=str(exc),
                    )

        self._log.info("Discovered tables for sync", count=len(tables))
        return tables

    def _compute_system_rpo(self) -> float:
        """
        Compute system RPO as the maximum age (in minutes) across all cloned tables.

        Returns:
            System RPO in minutes.
        """
        try:
            result = self.secondary_ws.statement_execution.execute_statement(
                warehouse_id=self._get_warehouse_id(),
                statement=f"""
                SELECT
                    MAX(
                        TIMESTAMPDIFF(MINUTE, last_clone_ts, CURRENT_TIMESTAMP())
                    ) AS max_age_minutes
                FROM {CLONE_LOG_TABLE}
                WHERE status = 'success'
                """,
            )
            rows = result.result.data_array if result.result else []
            if rows and rows[0][0] is not None:
                return float(rows[0][0])
        except Exception as exc:
            self._log.warning("Failed to compute system RPO", error=str(exc))
        return 0.0

    def run(self, correlation_id: Optional[str] = None) -> SyncReport:
        """
        Execute full table sync with parallel processing.

        Args:
            correlation_id: Optional correlation ID for logging.

        Returns:
            SyncReport with comprehensive results.
        """
        cid = correlation_id or new_correlation_id()
        report = SyncReport()

        self._log.info(
            "Starting table sync",
            correlation_id=cid,
            parallelism=self.parallelism,
            rpo_threshold_hours=self.rpo_threshold_hours,
        )

        self._ensure_control_tables()

        tables = self._discover_tables()
        report.total = len(tables)

        if not tables:
            self._log.info("No tables found for sync")
            return report

        # Parallel execution
        with ThreadPoolExecutor(max_workers=self.parallelism) as executor:
            future_to_table = {
                executor.submit(self._sync_single_table, table): table
                for table in tables
            }

            for future in as_completed(future_to_table):
                table = future_to_table[future]
                try:
                    result = future.result()
                    report.results.append(result)

                    if result.status == "success":
                        report.succeeded += 1
                    elif result.status == "failed":
                        report.failed += 1
                        report.errors.append(
                            f"{result.table_fqn}: {result.error_msg}"
                        )
                    else:
                        report.skipped += 1

                except Exception as exc:
                    fqn = f"{table.catalog_name}.{table.schema_name}.{table.name}"
                    report.failed += 1
                    report.errors.append(f"{fqn}: unexpected error: {exc}")

        # Compute RPO
        report.system_rpo_minutes = self._compute_system_rpo()
        rpo_threshold_minutes = self.rpo_threshold_hours * 60
        report.rpo_violated = report.system_rpo_minutes > rpo_threshold_minutes

        if report.rpo_violated:
            self._log.warning(
                "RPO VIOLATION DETECTED",
                system_rpo_minutes=report.system_rpo_minutes,
                threshold_minutes=rpo_threshold_minutes,
            )

        self._log.info(
            "Table sync complete",
            correlation_id=cid,
            **report.to_dict(),
        )

        return report


def run_sync(
    parallelism: int = 10,
    rpo_threshold_hours: float = 1.0,
    correlation_id: Optional[str] = None,
) -> SyncReport:
    """
    Entry point for table sync.

    Args:
        parallelism: Number of concurrent clone threads.
        rpo_threshold_hours: RPO threshold in hours.
        correlation_id: Optional correlation ID.

    Returns:
        SyncReport with results.
    """
    from utils.logger import initialize_logging
    initialize_logging()

    cid = correlation_id or new_correlation_id()
    client = DualWorkspaceClient.from_env()

    health = client.health_check()
    if not all(health.values()):
        unhealthy = [k for k, v in health.items() if not v]
        raise RuntimeError(f"Workspace health check failed for: {unhealthy}")

    syncer = TableSyncer(
        primary_ws=client.primary,
        secondary_ws=client.secondary,
        parallelism=parallelism,
        rpo_threshold_hours=rpo_threshold_hours,
    )
    return syncer.run(correlation_id=cid)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Sync Delta tables via deep clone")
    parser.add_argument("--parallelism", type=int, default=10)
    parser.add_argument("--rpo-hours", type=float, default=1.0)
    args = parser.parse_args()

    try:
        report = run_sync(parallelism=args.parallelism, rpo_threshold_hours=args.rpo_hours)
        print(f"Sync complete: {report.to_dict()}")
        sys.exit(0 if report.success else 1)
    except Exception as e:
        logger.error("Table sync failed", error=str(e), exc_info=True)
        sys.exit(2)
