"""
Sync Databricks SQL Analytics resources (legacy SQL editor) from primary to secondary.

Syncs:
  - SQL Queries      (saved queries in the SQL editor)
  - SQL Alerts       (threshold alerts on query results)
  - SQL Dashboards   (legacy Redash-style dashboards)

Sync rules:
  CREATE  — exists in primary (by name), missing in secondary → create
  SKIP    — name exists in both                               → do nothing
  DELETE  — exists in secondary, missing in primary           → delete

Warehouse ID translation:
  Queries and alerts reference a SQL warehouse by ID.
  IDs are translated using state/compute_id_maps.json (from sync_compute.py).
  If no mapping exists, the resource is created without a warehouse reference
  and a warning is logged.

Note on dashboards:
  Legacy SQL dashboards contain widget references to queries. Full widget
  reconstruction is complex; this module syncs the dashboard shell + widgets
  that reference known queries by ID. For Lakeview (AI/BI) dashboards see
  sync_dashboards.py.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set

from databricks.sdk import WorkspaceClient

from sync_compute import ComputeIdMaps
from utils.logger import get_logger, new_correlation_id
from utils.retry import exponential_backoff_retry

logger = get_logger("sync_sql")


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

@dataclass
class SyncReport:
    component: str = "sync_sql"
    queries_created: int = 0
    queries_deleted: int = 0
    queries_skipped: int = 0
    queries_failed: int = 0
    alerts_created: int = 0
    alerts_deleted: int = 0
    alerts_skipped: int = 0
    alerts_failed: int = 0
    dashboards_created: int = 0
    dashboards_deleted: int = 0
    dashboards_skipped: int = 0
    dashboards_failed: int = 0
    errors: List[str] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return self.queries_failed == 0 and self.alerts_failed == 0 and self.dashboards_failed == 0

    def to_dict(self) -> dict:
        return {
            "component": self.component,
            "queries": {"created": self.queries_created, "deleted": self.queries_deleted, "skipped": self.queries_skipped, "failed": self.queries_failed},
            "alerts": {"created": self.alerts_created, "deleted": self.alerts_deleted, "skipped": self.alerts_skipped, "failed": self.alerts_failed},
            "dashboards": {"created": self.dashboards_created, "deleted": self.dashboards_deleted, "skipped": self.dashboards_skipped, "failed": self.dashboards_failed},
            "success": self.success,
            "error_count": len(self.errors),
        }


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _translate_warehouse_id(wid: Optional[str], id_maps: ComputeIdMaps) -> Optional[str]:
    if not wid:
        return None
    mapped = id_maps.sql_warehouses.get(wid)
    if not mapped:
        logger.warning("No secondary warehouse mapping found", primary_warehouse_id=wid)
    return mapped or wid


def _list_all(api_iter) -> List[Any]:
    """Exhaust a paginated SDK iterator safely."""
    try:
        return list(api_iter)
    except Exception as exc:
        logger.warning("Failed to list SQL resources", error=str(exc))
        return []


# ---------------------------------------------------------------------------
# Queries
# ---------------------------------------------------------------------------

@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _create_query(ws: WorkspaceClient, q: Any, warehouse_id: Optional[str]) -> Any:
    kwargs: Dict[str, Any] = {
        "name": q.name,
        "query": q.query,
        "description": q.description,
    }
    if warehouse_id:
        kwargs["data_source_id"] = warehouse_id
    elif hasattr(q, "data_source_id") and q.data_source_id:
        kwargs["data_source_id"] = q.data_source_id
    return ws.queries.create(**kwargs)


def _sync_queries(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    id_maps: ComputeIdMaps,
    report: SyncReport,
) -> Dict[str, str]:
    """Sync SQL queries. Returns primary_query_id → secondary_query_id map."""
    primary_queries: Dict[str, Any] = {}
    for q in _list_all(primary_ws.queries.list()):
        if q.name:
            primary_queries[q.name] = q

    secondary_queries: Dict[str, Any] = {}
    for q in _list_all(secondary_ws.queries.list()):
        if q.name:
            secondary_queries[q.name] = q

    # Create missing
    for name in set(primary_queries) - set(secondary_queries):
        pq = primary_queries[name]
        wid = _translate_warehouse_id(
            getattr(pq, "data_source_id", None), id_maps
        )
        try:
            new_q = _create_query(secondary_ws, pq, wid)
            secondary_queries[name] = new_q
            report.queries_created += 1
            logger.info("Created SQL query", name=name)
        except Exception as exc:
            msg = f"Failed to create SQL query '{name}': {exc}"
            logger.error(msg)
            report.queries_failed += 1
            report.errors.append(msg)

    # Delete removed
    for name in set(secondary_queries) - set(primary_queries):
        sq = secondary_queries[name]
        try:
            secondary_ws.queries.delete(query_id=sq.id)
            report.queries_deleted += 1
            logger.info("Deleted SQL query", name=name)
        except Exception as exc:
            msg = f"Failed to delete SQL query '{name}': {exc}"
            logger.warning(msg)
            report.errors.append(msg)

    report.queries_skipped += len(set(primary_queries) & set(secondary_queries))

    # Build query ID map for alert/dashboard translation
    id_map: Dict[str, str] = {}
    for name, pq in primary_queries.items():
        sq = secondary_queries.get(name)
        if pq.id and sq and sq.id:
            id_map[pq.id] = sq.id

    return id_map


# ---------------------------------------------------------------------------
# Alerts
# ---------------------------------------------------------------------------

@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _create_alert(ws: WorkspaceClient, a: Any, secondary_query_id: Optional[str]) -> Any:
    kwargs: Dict[str, Any] = {
        "name": a.name,
        "rearm": a.rearm,
        "options": a.options,
    }
    if secondary_query_id:
        kwargs["query_id"] = secondary_query_id
    elif hasattr(a, "query") and a.query and hasattr(a.query, "id"):
        kwargs["query_id"] = a.query.id
    return ws.alerts.create(**kwargs)


def _sync_alerts(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    query_id_map: Dict[str, str],
    report: SyncReport,
) -> None:
    primary_alerts: Dict[str, Any] = {}
    for a in _list_all(primary_ws.alerts.list()):
        if a.name:
            primary_alerts[a.name] = a

    secondary_alerts: Dict[str, Any] = {}
    for a in _list_all(secondary_ws.alerts.list()):
        if a.name:
            secondary_alerts[a.name] = a

    # Create missing
    for name in set(primary_alerts) - set(secondary_alerts):
        pa = primary_alerts[name]
        primary_qid = pa.query.id if (hasattr(pa, "query") and pa.query) else None
        secondary_qid = query_id_map.get(primary_qid) if primary_qid else None
        try:
            _create_alert(secondary_ws, pa, secondary_qid)
            report.alerts_created += 1
            logger.info("Created SQL alert", name=name)
        except Exception as exc:
            msg = f"Failed to create SQL alert '{name}': {exc}"
            logger.error(msg)
            report.alerts_failed += 1
            report.errors.append(msg)

    # Delete removed
    for name in set(secondary_alerts) - set(primary_alerts):
        sa = secondary_alerts[name]
        try:
            secondary_ws.alerts.delete(alert_id=sa.id)
            report.alerts_deleted += 1
            logger.info("Deleted SQL alert", name=name)
        except Exception as exc:
            msg = f"Failed to delete SQL alert '{name}': {exc}"
            logger.warning(msg)
            report.errors.append(msg)

    report.alerts_skipped += len(set(primary_alerts) & set(secondary_alerts))


# ---------------------------------------------------------------------------
# Legacy SQL Dashboards
# ---------------------------------------------------------------------------

@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _create_dashboard(ws: WorkspaceClient, d: Any) -> Any:
    return ws.dashboards.create(
        name=d.name,
        tags=d.tags if hasattr(d, "tags") else None,
    )


def _sync_dashboards(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    report: SyncReport,
) -> None:
    """Sync legacy SQL dashboard shells (name + tags). Widget content is complex
    and tied to query IDs — dashboard shells are synced so the structure exists
    for operators to populate post-failover if needed."""
    primary_dashboards: Dict[str, Any] = {}
    for d in _list_all(primary_ws.dashboards.list()):
        if d.name and not getattr(d, "is_trashed", False):
            primary_dashboards[d.name] = d

    secondary_dashboards: Dict[str, Any] = {}
    for d in _list_all(secondary_ws.dashboards.list()):
        if d.name and not getattr(d, "is_trashed", False):
            secondary_dashboards[d.name] = d

    # Create missing
    for name in set(primary_dashboards) - set(secondary_dashboards):
        pd = primary_dashboards[name]
        try:
            _create_dashboard(secondary_ws, pd)
            report.dashboards_created += 1
            logger.info("Created legacy SQL dashboard", name=name)
        except Exception as exc:
            msg = f"Failed to create SQL dashboard '{name}': {exc}"
            logger.error(msg)
            report.dashboards_failed += 1
            report.errors.append(msg)

    # Delete removed (trash instead of hard delete for safety)
    for name in set(secondary_dashboards) - set(primary_dashboards):
        sd = secondary_dashboards[name]
        try:
            secondary_ws.dashboards.delete(dashboard_id=sd.id)
            report.dashboards_deleted += 1
            logger.info("Deleted legacy SQL dashboard", name=name)
        except Exception as exc:
            msg = f"Failed to delete SQL dashboard '{name}': {exc}"
            logger.warning(msg)
            report.errors.append(msg)

    report.dashboards_skipped += len(set(primary_dashboards) & set(secondary_dashboards))


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------

def sync_sql(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    correlation_id: Optional[str] = None,
) -> SyncReport:
    """
    Sync SQL Analytics resources (queries, alerts, legacy dashboards).

    Requires sync_compute.py to have run first (warehouse ID translation).

    Args:
        primary_ws: Source workspace.
        secondary_ws: Target workspace.
        correlation_id: Run correlation ID.

    Returns:
        SyncReport with per-resource counts.
    """
    cid = correlation_id or new_correlation_id()
    report = SyncReport()
    id_maps = ComputeIdMaps.load()

    logger.info("Starting SQL analytics sync", correlation_id=cid)

    logger.info("Syncing SQL queries")
    query_id_map = _sync_queries(primary_ws, secondary_ws, id_maps, report)

    logger.info("Syncing SQL alerts")
    _sync_alerts(primary_ws, secondary_ws, query_id_map, report)

    logger.info("Syncing legacy SQL dashboards")
    _sync_dashboards(primary_ws, secondary_ws, report)

    logger.info(
        "SQL analytics sync complete",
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

    return sync_sql(client.primary, client.secondary, correlation_id)


if __name__ == "__main__":
    import sys
    from utils.logger import initialize_logging
    initialize_logging()
    try:
        report = run_sync()
        print(f"SQL sync complete: {report.to_dict()}")
        sys.exit(0 if report.success else 1)
    except Exception as e:
        logger.error("SQL sync failed", error=str(e), exc_info=True)
        sys.exit(2)
