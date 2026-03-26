"""
Sync Unity Catalog catalogs and schemas from primary to secondary workspace.

- Lists all catalogs from primary (excluding system catalogs)
- Creates catalogs in secondary with mapped ADLS storage roots
- Lists and creates all schemas within each catalog
- Preserves catalog/schema properties and comments
"""

from __future__ import annotations

import csv
import os
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Iterator, List, Optional, Set, Tuple

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import (
    CatalogInfo,
    SchemaInfo,
)

from utils.logger import get_logger, new_correlation_id
from utils.retry import exponential_backoff_retry
from utils.workspace_client import DualWorkspaceClient

logger = get_logger("sync_catalogs_schemas")

# Catalogs that should never be synced
EXCLUDED_CATALOGS: Set[str] = {
    "system",
    "__databricks_internal",
    "hive_metastore",
    "samples",
    "main",
}


def _is_system_workspace_catalog(catalog: "CatalogInfo") -> bool:
    """
    Return True only for Databricks-auto-generated workspace system catalogs.

    These have names like 'adb_centralindia_primary_7405617632677144' and use
    Databricks-managed ADLS storage.  User catalogs that happen to use managed
    storage (storage_root also contains 'dbfsadb') must NOT be excluded.

    Detection: auto-generated catalogs always start with 'adb_'.
    """
    name = catalog.name or ""
    return name.startswith("adb_")


@dataclass
class SyncReport:
    """Summary of a catalog/schema sync operation."""
    component: str
    catalogs_created: int = 0
    catalogs_skipped: int = 0
    catalogs_failed: int = 0
    schemas_created: int = 0
    schemas_skipped: int = 0
    schemas_failed: int = 0
    errors: List[str] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return self.catalogs_failed == 0 and self.schemas_failed == 0

    def to_dict(self) -> dict:
        return {
            "component": self.component,
            "catalogs_created": self.catalogs_created,
            "catalogs_skipped": self.catalogs_skipped,
            "catalogs_failed": self.catalogs_failed,
            "schemas_created": self.schemas_created,
            "schemas_skipped": self.schemas_skipped,
            "schemas_failed": self.schemas_failed,
            "success": self.success,
            "errors": self.errors,
        }


_CONFIG_DIR = Path(__file__).parent / "config"


def _load_url_prefix_mappings() -> List[Tuple[str, str]]:
    """
    Load (primary_url_prefix, secondary_url_prefix) pairs from ext_location_mapping.csv.

    Returns a list of (primary, secondary) URL prefix tuples stripped of trailing slashes,
    sorted longest-first so the most specific match wins.
    """
    csv_path = _CONFIG_DIR / "ext_location_mapping.csv"
    mappings: List[Tuple[str, str]] = []
    try:
        with open(csv_path, newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                p = row.get("primary_url", "").rstrip("/")
                s = row.get("secondary_url", "").rstrip("/")
                if p and s:
                    mappings.append((p, s))
    except Exception as exc:
        logger.warning(
            "Could not load ext_location_mapping.csv for URL prefix mapping",
            error=str(exc),
        )
    # Longest prefix first so most-specific match wins
    return sorted(mappings, key=lambda t: len(t[0]), reverse=True)


def _remap_storage_root(primary_url: Optional[str], secondary_adls: str) -> Optional[str]:
    """
    Remap a primary ADLS storage root URL to the secondary equivalent.

    Resolution order:
      1. Full URL prefix match from ext_location_mapping.csv — replaces both the
         account name AND the path component (e.g. metastore/workspace ID).
         Covers Databricks-managed storage (abfss://...@dbfsadb*.../7405...).
      2. Account-name-only replacement using PRIMARY_ADLS_ACCOUNT /
         SECONDARY_ADLS_ACCOUNT env vars — covers user-managed ADLS containers.

    Args:
        primary_url: Storage root URL from primary catalog/schema.
        secondary_adls: Secondary ADLS account name (env-var fallback, step 2 only).

    Returns:
        Remapped URL, or None if input is None.
    """
    if not primary_url:
        return None

    url = primary_url.rstrip("/")

    # 1. Full URL prefix replacement via CSV (handles account name + path changes)
    for p_prefix, s_prefix in _load_url_prefix_mappings():
        if url == p_prefix or url.startswith(p_prefix + "/"):
            remapped = s_prefix + url[len(p_prefix):]
            logger.debug(
                "Remapped storage root via CSV prefix mapping",
                primary_url=primary_url,
                remapped=remapped,
            )
            return remapped

    # 2. Account-name-only replacement (user ADLS: only account name differs)
    env_primary = os.getenv("PRIMARY_ADLS_ACCOUNT", "")
    if env_primary and env_primary in url:
        return url.replace(env_primary, secondary_adls)

    logger.warning(
        "Could not remap storage root: no CSV prefix or env var account name matched",
        primary_url=primary_url,
        env_primary=env_primary,
    )
    return primary_url


def _ensure_catalog(
    secondary_ws: WorkspaceClient,
    catalog: CatalogInfo,
    secondary_adls: str,
    existing_catalogs: Dict[str, CatalogInfo],
) -> str:
    """
    Create a catalog in secondary if it does not exist.

    If creation fails with "External Location does not exist" (the primary catalog
    uses a storage root backed by an ADLS account that has no corresponding external
    location in secondary), the catalog is re-created without a storage_root so it
    falls back to the secondary metastore's managed storage.  A warning is logged.

    Args:
        secondary_ws: Target workspace client.
        catalog: Source catalog info from primary.
        secondary_adls: Secondary ADLS account name for storage root remapping.
        existing_catalogs: Existing catalogs in secondary (keyed by name).

    Returns:
        'created' | 'skipped'
    """
    name = catalog.name
    if not name:
        return "skipped"

    if name in existing_catalogs:
        logger.debug("Catalog already exists in secondary, skipping", catalog=name)
        return "skipped"

    storage_root = _remap_storage_root(catalog.storage_root, secondary_adls)

    kwargs: dict = {
        "name": name,
        "comment": catalog.comment or f"DR sync of catalog: {name}",
    }
    if storage_root:
        kwargs["storage_root"] = storage_root
    if catalog.properties:
        kwargs["properties"] = catalog.properties

    @exponential_backoff_retry(max_retries=3, base_delay=2.0)
    def _do_create(**kw: dict) -> None:
        secondary_ws.catalogs.create(**kw)

    try:
        _do_create(**kwargs)
        logger.info("Created catalog in secondary", catalog=name, storage_root=storage_root)
    except Exception as exc:
        exc_str = str(exc)
        if storage_root and (
            "External Location" in exc_str and "does not exist" in exc_str
            or "Metastore storage root URL does not exist" in exc_str
        ):
            # The remapped storage root is not covered by any external location in
            # secondary.  Fall back to secondary metastore's managed storage (from CSV).
            _, secondary_managed_url = next(
                iter(_load_url_prefix_mappings()), (None, None)
            )
            fallback_root = secondary_managed_url or None
            logger.warning(
                "Storage root not covered by external location; "
                "falling back to secondary managed storage.",
                catalog=name,
                attempted_storage_root=storage_root,
                fallback_storage_root=fallback_root,
            )
            kwargs["storage_root"] = fallback_root
            if fallback_root is None:
                kwargs.pop("storage_root", None)
            _do_create(**kwargs)
            logger.info(
                "Created catalog in secondary (managed storage fallback)",
                catalog=name,
                storage_root=fallback_root,
            )
        else:
            raise

    return "created"


@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _ensure_schema(
    secondary_ws: WorkspaceClient,
    schema: SchemaInfo,
    existing_schemas: Set[str],
) -> str:
    """
    Create a schema in secondary if it does not exist.

    Args:
        secondary_ws: Target workspace client.
        schema: Source schema info from primary.
        existing_schemas: Set of fully-qualified existing schema names in secondary.

    Returns:
        'created' | 'skipped'
    """
    catalog_name = schema.catalog_name
    schema_name = schema.name
    fqn = f"{catalog_name}.{schema_name}"

    if fqn in existing_schemas:
        logger.debug("Schema already exists, skipping", schema=fqn)
        return "skipped"

    # Skip system/information schemas
    if schema_name in ("information_schema",):
        return "skipped"

    kwargs: dict = {
        "catalog_name": catalog_name,
        "name": schema_name,
        "comment": schema.comment or f"DR sync of schema: {fqn}",
    }
    if schema.properties:
        kwargs["properties"] = schema.properties
    if schema.storage_root:
        secondary_adls = os.getenv("SECONDARY_ADLS_ACCOUNT", "adlssilake")
        kwargs["storage_root"] = _remap_storage_root(schema.storage_root, secondary_adls)

    secondary_ws.schemas.create(**kwargs)
    logger.info("Created schema in secondary", schema=fqn)
    return "created"


def sync_catalogs_and_schemas(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    correlation_id: Optional[str] = None,
) -> SyncReport:
    """
    Sync all catalogs and schemas from primary to secondary workspace.

    Args:
        primary_ws: Primary workspace client (source).
        secondary_ws: Secondary workspace client (target).
        correlation_id: Optional correlation ID for logging.

    Returns:
        SyncReport with sync results.
    """
    cid = correlation_id or new_correlation_id()
    report = SyncReport(component="catalogs_schemas")
    secondary_adls = os.getenv("SECONDARY_ADLS_ACCOUNT", "adlssilake")

    logger.info("Starting catalog/schema sync", correlation_id=cid)

    # Fetch primary catalogs
    try:
        primary_catalogs = [
            c for c in primary_ws.catalogs.list()
            if c.name and c.name not in EXCLUDED_CATALOGS
            and not _is_system_workspace_catalog(c)
        ]
        logger.info("Found catalogs in primary", count=len(primary_catalogs))
    except Exception as exc:
        msg = f"Failed to list primary catalogs: {exc}"
        logger.error(msg)
        report.catalogs_failed += 1
        report.errors.append(msg)
        return report

    # Fetch existing catalogs in secondary
    try:
        existing_catalogs: Dict[str, CatalogInfo] = {
            c.name: c
            for c in secondary_ws.catalogs.list()
            if c.name and c.name not in EXCLUDED_CATALOGS
        }
    except Exception as exc:
        msg = f"Failed to list secondary catalogs: {exc}"
        logger.error(msg)
        report.catalogs_failed += len(primary_catalogs)
        report.errors.append(msg)
        return report

    # Sync each catalog
    for catalog in primary_catalogs:
        try:
            action = _ensure_catalog(secondary_ws, catalog, secondary_adls, existing_catalogs)
            if action == "created":
                report.catalogs_created += 1
                # Refresh existing_catalogs so schema sync sees the new catalog
                existing_catalogs[catalog.name] = catalog  # type: ignore[index]
            else:
                report.catalogs_skipped += 1
        except Exception as exc:
            msg = f"Failed to sync catalog '{catalog.name}': {exc}"
            logger.error(msg, catalog=catalog.name)
            report.catalogs_failed += 1
            report.errors.append(msg)
            continue  # Skip schemas for failed catalog

        # Sync schemas in this catalog
        try:
            primary_schemas = [
                s for s in primary_ws.schemas.list(catalog_name=catalog.name)
                if s.name != "information_schema"
            ]
        except Exception as exc:
            msg = f"Failed to list schemas for catalog '{catalog.name}': {exc}"
            logger.error(msg)
            report.schemas_failed += 1
            report.errors.append(msg)
            continue

        # Fetch existing schemas in secondary for this catalog
        try:
            existing_schemas: Set[str] = {
                f"{s.catalog_name}.{s.name}"
                for s in secondary_ws.schemas.list(catalog_name=catalog.name)
                if s.name != "information_schema"
            }
        except Exception as exc:
            msg = f"Failed to list secondary schemas for catalog '{catalog.name}': {exc}"
            logger.error(msg)
            existing_schemas = set()

        for schema in primary_schemas:
            try:
                action = _ensure_schema(secondary_ws, schema, existing_schemas)
                if action == "created":
                    report.schemas_created += 1
                else:
                    report.schemas_skipped += 1
            except Exception as exc:
                msg = f"Failed to sync schema '{catalog.name}.{schema.name}': {exc}"
                logger.error(msg, schema=f"{catalog.name}.{schema.name}")
                report.schemas_failed += 1
                report.errors.append(msg)

    logger.info(
        "Catalog/schema sync complete",
        correlation_id=cid,
        **{k: v for k, v in report.to_dict().items() if k != "errors"},
    )
    return report


def run_sync(correlation_id: Optional[str] = None) -> SyncReport:
    """
    Entry point for catalog/schema sync.

    Args:
        correlation_id: Optional correlation ID (generated if not provided).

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

    return sync_catalogs_and_schemas(client.primary, client.secondary, cid)


if __name__ == "__main__":
    from utils.logger import initialize_logging
    initialize_logging()

    try:
        report = run_sync()
        print(f"Sync complete: {report.to_dict()}")
        sys.exit(0 if report.success else 1)
    except Exception as e:
        logger.error("Catalog sync failed", error=str(e), exc_info=True)
        sys.exit(2)
