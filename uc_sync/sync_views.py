"""
Sync Unity Catalog views from primary to secondary workspace.

- Lists all views from primary workspace
- Gets DDL via SHOW CREATE TABLE
- Substitutes primary catalog/workspace references with secondary equivalents
- Creates/replaces views using topological dependency order
"""

from __future__ import annotations

import re
import sys
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import TableInfo, TableType

from utils.logger import get_logger, new_correlation_id
from utils.retry import exponential_backoff_retry
from utils.workspace_client import DualWorkspaceClient

logger = get_logger("sync_views")

EXCLUDED_CATALOGS: Set[str] = {
    "system", "__databricks_internal", "hive_metastore", "samples", "main"
}
EXCLUDED_SCHEMAS: Set[str] = {"information_schema"}


@dataclass
class ViewInfo:
    """Metadata about a view to be synced."""
    catalog_name: str
    schema_name: str
    view_name: str
    definition: str
    referenced_objects: List[str] = field(default_factory=list)

    @property
    def fqn(self) -> str:
        return f"{self.catalog_name}.{self.schema_name}.{self.view_name}"


@dataclass
class SyncReport:
    component: str = "sync_views"
    created: int = 0
    updated: int = 0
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
            "updated": self.updated,
            "skipped": self.skipped,
            "failed": self.failed,
            "success": self.success,
            "errors": self.errors[:20],  # Limit error list in report
        }


def _get_view_ddl(ws: WorkspaceClient, warehouse_id: str, fqn: str) -> str:
    """
    Get CREATE VIEW DDL for a view via SHOW CREATE TABLE.

    Args:
        ws: Workspace client.
        warehouse_id: SQL warehouse ID for query execution.
        fqn: Fully-qualified view name.

    Returns:
        CREATE VIEW SQL statement.

    Raises:
        RuntimeError: If DDL retrieval fails.
    """
    result = ws.statement_execution.execute_statement(
        warehouse_id=warehouse_id,
        statement=f"SHOW CREATE TABLE {fqn}",
    )
    rows = result.result.data_array if result.result else []
    if not rows or not rows[0]:
        raise RuntimeError(f"Empty DDL returned for view {fqn}")
    return str(rows[0][0])


def _substitute_catalog_references(
    ddl: str,
    primary_catalog: str,
    secondary_catalog: str,
) -> str:
    """
    Replace primary catalog references with secondary catalog name in view DDL.

    Handles patterns like:
      - catalog.schema.table
      - `catalog`.`schema`.`table`

    Args:
        ddl: Original CREATE VIEW DDL from primary.
        primary_catalog: Primary catalog name to replace.
        secondary_catalog: Secondary catalog name to use.

    Returns:
        Modified DDL with secondary catalog references.
    """
    # Match backtick-quoted and unquoted catalog references
    patterns = [
        (rf"`{re.escape(primary_catalog)}`", f"`{secondary_catalog}`"),
        (rf"\b{re.escape(primary_catalog)}\b(?=\.)", secondary_catalog),
    ]
    result = ddl
    for pattern, replacement in patterns:
        result = re.sub(pattern, replacement, result)
    return result


def _extract_view_dependencies(ddl: str) -> Set[str]:
    """
    Extract catalog.schema.table/view references from a view's DDL.

    Args:
        ddl: CREATE VIEW DDL statement.

    Returns:
        Set of referenced fully-qualified object names.
    """
    # Match backtick-quoted and unquoted 3-part names
    deps: Set[str] = set()
    pattern = r"`?(\w+)`?\.`?(\w+)`?\.`?(\w+)`?"
    for match in re.finditer(pattern, ddl, re.IGNORECASE):
        catalog, schema, name = match.groups()
        if catalog.upper() not in ("CREATE", "OR", "REPLACE", "VIEW", "AS", "SELECT", "FROM"):
            deps.add(f"{catalog}.{schema}.{name}")
    return deps


def _topological_sort(views: List[ViewInfo]) -> List[ViewInfo]:
    """
    Sort views in dependency order so referenced views are created first.

    Uses Kahn's algorithm for topological sort.

    Args:
        views: List of ViewInfo objects with dependency information.

    Returns:
        Sorted list with dependencies before dependents.

    Note:
        Cycles (mutual view references) are broken by including remaining views at end.
    """
    fqn_to_view: Dict[str, ViewInfo] = {v.fqn: v for v in views}
    all_fqns: Set[str] = set(fqn_to_view.keys())

    # Build adjacency: fqn -> set of fqns that depend on it
    dependents: Dict[str, Set[str]] = defaultdict(set)
    in_degree: Dict[str, int] = {fqn: 0 for fqn in all_fqns}

    for view in views:
        for dep in view.referenced_objects:
            # Only count in-degree for deps that are also views in our sync set
            if dep in all_fqns and dep != view.fqn:
                dependents[dep].add(view.fqn)
                in_degree[view.fqn] += 1

    # Start with views that have no dependencies
    queue: deque[str] = deque(fqn for fqn, deg in in_degree.items() if deg == 0)
    sorted_views: List[ViewInfo] = []

    while queue:
        fqn = queue.popleft()
        sorted_views.append(fqn_to_view[fqn])
        for dependent_fqn in dependents.get(fqn, set()):
            in_degree[dependent_fqn] -= 1
            if in_degree[dependent_fqn] == 0:
                queue.append(dependent_fqn)

    # Handle remaining views (cycle detected - include them at end)
    remaining_fqns = all_fqns - {v.fqn for v in sorted_views}
    if remaining_fqns:
        logger.warning(
            "Possible view dependency cycle detected, including remaining views at end",
            count=len(remaining_fqns),
            views=list(remaining_fqns)[:10],
        )
        sorted_views.extend(fqn_to_view[fqn] for fqn in remaining_fqns)

    return sorted_views


def _get_warehouse_id(ws: WorkspaceClient) -> str:
    """Get the first available SQL warehouse ID."""
    warehouses = list(ws.warehouses.list())
    if not warehouses:
        raise RuntimeError("No SQL warehouses available in workspace")
    return warehouses[0].id  # type: ignore[return-value]


@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _upsert_view(
    ws: WorkspaceClient,
    warehouse_id: str,
    view: ViewInfo,
    existing_views: Set[str],
) -> str:
    """
    Create or replace a view in the secondary workspace.

    Args:
        ws: Secondary workspace client.
        warehouse_id: SQL warehouse ID.
        view: ViewInfo with DDL and metadata.
        existing_views: Set of FQNs of views already in secondary.

    Returns:
        'created' | 'updated' | 'failed'
    """
    ws.statement_execution.execute_statement(
        warehouse_id=warehouse_id,
        statement=view.definition,
    )

    if view.fqn in existing_views:
        return "updated"
    return "created"


def sync_views(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    correlation_id: Optional[str] = None,
) -> SyncReport:
    """
    Sync all views from primary to secondary workspace.

    Args:
        primary_ws: Primary workspace client (source).
        secondary_ws: Secondary workspace client (target).
        correlation_id: Optional correlation ID for logging.

    Returns:
        SyncReport with results.
    """
    cid = correlation_id or new_correlation_id()
    report = SyncReport()

    logger.info("Starting view sync", correlation_id=cid)

    try:
        primary_wh_id = _get_warehouse_id(primary_ws)
        secondary_wh_id = _get_warehouse_id(secondary_ws)
    except RuntimeError as exc:
        logger.error("Failed to get warehouse IDs", error=str(exc))
        report.failed += 1
        report.errors.append(str(exc))
        return report

    # Discover all views in primary
    all_views: List[ViewInfo] = []

    try:
        catalogs = [
            c for c in primary_ws.catalogs.list()
            if c.name and c.name not in EXCLUDED_CATALOGS
        ]
    except Exception as exc:
        logger.error("Failed to list catalogs", error=str(exc))
        report.failed += 1
        report.errors.append(str(exc))
        return report

    for catalog in catalogs:
        try:
            schemas = [
                s for s in primary_ws.schemas.list(catalog_name=catalog.name)
                if s.name and s.name not in EXCLUDED_SCHEMAS
            ]
        except Exception as exc:
            logger.warning("Failed to list schemas", catalog=catalog.name, error=str(exc))
            continue

        for schema in schemas:
            try:
                tables = list(primary_ws.tables.list(
                    catalog_name=catalog.name,
                    schema_name=schema.name,
                ))
            except Exception as exc:
                logger.warning(
                    "Failed to list tables/views",
                    catalog=catalog.name,
                    schema=schema.name,
                    error=str(exc),
                )
                continue

            for table in tables:
                if table.table_type not in (TableType.VIEW, TableType.MATERIALIZED_VIEW):
                    continue

                fqn = f"{catalog.name}.{schema.name}.{table.name}"
                try:
                    ddl = _get_view_ddl(primary_ws, primary_wh_id, fqn)
                    deps = _extract_view_dependencies(ddl)
                    all_views.append(ViewInfo(
                        catalog_name=catalog.name,
                        schema_name=schema.name,
                        view_name=table.name,  # type: ignore[arg-type]
                        definition=ddl,
                        referenced_objects=list(deps),
                    ))
                except Exception as exc:
                    logger.warning("Failed to get view DDL", view=fqn, error=str(exc))
                    report.failed += 1
                    report.errors.append(f"DDL failure for {fqn}: {exc}")

    logger.info("Discovered views in primary", count=len(all_views))

    if not all_views:
        logger.info("No views to sync")
        return report

    # Sort by dependency order
    sorted_views = _topological_sort(all_views)

    # Get existing views in secondary
    existing_views: Set[str] = set()
    for catalog in catalogs:
        try:
            for schema in secondary_ws.schemas.list(catalog_name=catalog.name):
                if schema.name in EXCLUDED_SCHEMAS:
                    continue
                for table in secondary_ws.tables.list(
                    catalog_name=catalog.name,
                    schema_name=schema.name,
                ):
                    if table.table_type in (TableType.VIEW, TableType.MATERIALIZED_VIEW):
                        existing_views.add(
                            f"{catalog.name}.{schema.name}.{table.name}"
                        )
        except Exception:
            pass

    # Create/update views in dependency order
    for view in sorted_views:
        # Substitute primary catalog refs with secondary equivalents
        modified_ddl = view.definition
        modified_ddl = _substitute_catalog_references(
            modified_ddl, view.catalog_name, view.catalog_name
        )

        # Ensure CREATE OR REPLACE semantics
        if not re.search(r"\bOR\s+REPLACE\b", modified_ddl, re.IGNORECASE):
            modified_ddl = re.sub(
                r"\bCREATE\s+VIEW\b",
                "CREATE OR REPLACE VIEW",
                modified_ddl,
                flags=re.IGNORECASE,
                count=1,
            )

        updated_view = ViewInfo(
            catalog_name=view.catalog_name,
            schema_name=view.schema_name,
            view_name=view.view_name,
            definition=modified_ddl,
        )

        try:
            action = _upsert_view(secondary_ws, secondary_wh_id, updated_view, existing_views)
            if action == "created":
                report.created += 1
            elif action == "updated":
                report.updated += 1
            logger.debug("View synced", view=view.fqn, action=action)
        except Exception as exc:
            msg = f"Failed to sync view '{view.fqn}': {exc}"
            logger.error(msg, view=view.fqn)
            report.failed += 1
            report.errors.append(msg)

    logger.info(
        "View sync complete",
        correlation_id=cid,
        **{k: v for k, v in report.to_dict().items() if k != "errors"},
    )
    return report


def run_sync(correlation_id: Optional[str] = None) -> SyncReport:
    """Entry point for view sync."""
    from utils.logger import initialize_logging
    initialize_logging()

    cid = correlation_id or new_correlation_id()
    client = DualWorkspaceClient.from_env()

    health = client.health_check()
    if not all(health.values()):
        unhealthy = [k for k, v in health.items() if not v]
        raise RuntimeError(f"Workspace health check failed for: {unhealthy}")

    return sync_views(client.primary, client.secondary, cid)


if __name__ == "__main__":
    from utils.logger import initialize_logging
    initialize_logging()

    try:
        report = run_sync()
        print(f"View sync complete: {report.to_dict()}")
        sys.exit(0 if report.success else 1)
    except Exception as e:
        logger.error("View sync failed", error=str(e), exc_info=True)
        sys.exit(2)
