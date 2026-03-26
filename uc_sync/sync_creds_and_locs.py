"""
Sync Unity Catalog storage credentials and external locations
from primary workspace to secondary (DR) workspace.

Reads mapping CSVs:
  - config/azure_cred_mapping.csv
  - config/ext_location_mapping.csv

Returns a SyncReport with counts: created, updated, skipped, failed.
"""

from __future__ import annotations

import csv
import os
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import (
    AzureManagedIdentityRequest,
    StorageCredentialInfo,
    ExternalLocationInfo,
)

from utils.logger import get_logger, new_correlation_id
from utils.retry import exponential_backoff_retry, RetryableError
from utils.workspace_client import DualWorkspaceClient

logger = get_logger("sync_creds_and_locs")

# ---------------------------------------------------------------------------
# Data models
# ---------------------------------------------------------------------------

@dataclass
class CredentialMapping:
    primary_cred_name: str
    secondary_cred_name: str
    primary_access_connector_id: str
    secondary_access_connector_id: str
    primary_managed_identity_id: str
    secondary_managed_identity_id: str


@dataclass
class ExtLocationMapping:
    primary_location_name: str
    secondary_location_name: str
    primary_url: str
    secondary_url: str
    primary_credential_name: str
    secondary_credential_name: str


@dataclass
class SyncReport:
    """Summary of a sync operation."""
    component: str
    created: int = 0
    updated: int = 0
    skipped: int = 0
    failed: int = 0
    errors: List[str] = field(default_factory=list)

    @property
    def total(self) -> int:
        return self.created + self.updated + self.skipped + self.failed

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
            "total": self.total,
            "success": self.success,
            "errors": self.errors,
        }


# ---------------------------------------------------------------------------
# CSV readers
# ---------------------------------------------------------------------------

CONFIG_DIR = Path(__file__).parent / "config"


def load_credential_mappings() -> List[CredentialMapping]:
    """
    Load storage credential mappings from azure_cred_mapping.csv.

    Returns:
        List of CredentialMapping objects.

    Raises:
        FileNotFoundError: If the mapping CSV does not exist.
        ValueError: If required columns are missing.
    """
    csv_path = CONFIG_DIR / "azure_cred_mapping.csv"
    if not csv_path.exists():
        raise FileNotFoundError(f"Credential mapping CSV not found: {csv_path}")

    mappings: List[CredentialMapping] = []
    required_cols = {
        "primary_cred_name", "secondary_cred_name",
        "primary_access_connector_id", "secondary_access_connector_id",
        "primary_managed_identity_id", "secondary_managed_identity_id",
    }

    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        if not required_cols.issubset(set(reader.fieldnames or [])):
            missing = required_cols - set(reader.fieldnames or [])
            raise ValueError(f"Credential mapping CSV missing columns: {missing}")

        for row in reader:
            mappings.append(CredentialMapping(
                primary_cred_name=row["primary_cred_name"].strip(),
                secondary_cred_name=row["secondary_cred_name"].strip(),
                primary_access_connector_id=row["primary_access_connector_id"].strip(),
                secondary_access_connector_id=row["secondary_access_connector_id"].strip(),
                primary_managed_identity_id=row["primary_managed_identity_id"].strip(),
                secondary_managed_identity_id=row["secondary_managed_identity_id"].strip(),
            ))

    logger.info("Loaded credential mappings", count=len(mappings))
    return mappings


def load_ext_location_mappings() -> List[ExtLocationMapping]:
    """
    Load external location mappings from ext_location_mapping.csv.

    Returns:
        List of ExtLocationMapping objects.

    Raises:
        FileNotFoundError: If the mapping CSV does not exist.
    """
    csv_path = CONFIG_DIR / "ext_location_mapping.csv"
    if not csv_path.exists():
        raise FileNotFoundError(f"External location mapping CSV not found: {csv_path}")

    mappings: List[ExtLocationMapping] = []

    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            mappings.append(ExtLocationMapping(
                primary_location_name=row["primary_location_name"].strip(),
                secondary_location_name=row["secondary_location_name"].strip(),
                primary_url=row["primary_url"].strip(),
                secondary_url=row["secondary_url"].strip(),
                primary_credential_name=row["primary_credential_name"].strip(),
                secondary_credential_name=row["secondary_credential_name"].strip(),
            ))

    logger.info("Loaded external location mappings", count=len(mappings))
    return mappings


# ---------------------------------------------------------------------------
# Storage credential sync
# ---------------------------------------------------------------------------

@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _upsert_storage_credential(
    ws: WorkspaceClient,
    mapping: CredentialMapping,
    existing: Dict[str, StorageCredentialInfo],
) -> str:
    """
    Create or update a storage credential in the target workspace.

    Args:
        ws: Target workspace client.
        mapping: Credential mapping configuration.
        existing: Dict of existing credentials keyed by name.

    Returns:
        'created' | 'updated' | 'skipped'
    """
    name = mapping.secondary_cred_name
    identity_req = AzureManagedIdentityRequest(
        access_connector_id=mapping.secondary_access_connector_id,
        managed_identity_id=mapping.secondary_managed_identity_id or None,
    )

    if name in existing:
        existing_cred = existing[name]
        # Check if access connector ID matches - update if different
        existing_connector = (
            existing_cred.azure_managed_identity.access_connector_id
            if existing_cred.azure_managed_identity else None
        )
        if existing_connector == mapping.secondary_access_connector_id:
            logger.debug("Storage credential unchanged, skipping", name=name)
            return "skipped"

        ws.storage_credentials.update(
            name=name,
            azure_managed_identity=identity_req,
            comment=f"DR sync from primary credential: {mapping.primary_cred_name}",
        )
        logger.info("Updated storage credential", name=name)
        return "updated"
    else:
        ws.storage_credentials.create(
            name=name,
            azure_managed_identity=identity_req,
            comment=f"DR sync from primary credential: {mapping.primary_cred_name}",
            read_only=False,
        )
        logger.info("Created storage credential", name=name)
        return "created"


def sync_storage_credentials(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    cred_id: Optional[str] = None,
) -> SyncReport:
    """
    Sync storage credentials from primary to secondary workspace.

    Args:
        primary_ws: Primary workspace client (source).
        secondary_ws: Secondary workspace client (target).
        cred_id: Optional correlation ID for logging.

    Returns:
        SyncReport with sync results.
    """
    correlation_id = cred_id or new_correlation_id()
    report = SyncReport(component="storage_credentials")

    logger.info("Starting storage credential sync", correlation_id=correlation_id)

    # Load mappings
    try:
        mappings = load_credential_mappings()
    except (FileNotFoundError, ValueError) as exc:
        msg = f"Failed to load credential mappings: {exc}"
        logger.error(msg)
        report.failed += 1
        report.errors.append(msg)
        return report

    # Get existing credentials in secondary
    try:
        existing_list = list(secondary_ws.storage_credentials.list())
        existing: Dict[str, StorageCredentialInfo] = {c.name: c for c in existing_list if c.name}
        logger.info("Fetched existing secondary credentials", count=len(existing))
    except Exception as exc:
        msg = f"Failed to list secondary storage credentials: {exc}"
        logger.error(msg)
        report.failed += len(mappings)
        report.errors.append(msg)
        return report

    # Process each mapping
    for mapping in mappings:
        try:
            action = _upsert_storage_credential(secondary_ws, mapping, existing)
            if action == "created":
                report.created += 1
            elif action == "updated":
                report.updated += 1
            else:
                report.skipped += 1
        except Exception as exc:
            msg = f"Failed to sync credential '{mapping.secondary_cred_name}': {exc}"
            logger.error(msg, credential=mapping.secondary_cred_name)
            report.failed += 1
            report.errors.append(msg)

    logger.info(
        "Storage credential sync complete",
        correlation_id=correlation_id,
        **{k: v for k, v in report.to_dict().items() if k != "errors"},
    )
    return report


# ---------------------------------------------------------------------------
# External location sync
# ---------------------------------------------------------------------------

@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _validate_external_location(ws: WorkspaceClient, location_name: str) -> bool:
    """
    Validate an external location after creation/update.

    Args:
        ws: Workspace client.
        location_name: External location name to validate.

    Returns:
        True if validation passed.
    """
    try:
        ws.external_locations.validate(
            external_location_name=location_name,
        )
        logger.info("External location validated", location=location_name)
        return True
    except Exception as exc:
        logger.warning(
            "External location validation failed",
            location=location_name,
            error=str(exc),
        )
        return False


@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _upsert_external_location(
    ws: WorkspaceClient,
    mapping: ExtLocationMapping,
    existing: Dict[str, ExternalLocationInfo],
) -> str:
    """
    Create or update an external location in the target workspace.

    Args:
        ws: Target workspace client.
        mapping: External location mapping configuration.
        existing: Dict of existing locations keyed by name.

    Returns:
        'created' | 'updated' | 'skipped'
    """
    name = mapping.secondary_location_name

    if name in existing:
        existing_loc = existing[name]
        if (
            existing_loc.url == mapping.secondary_url
            and existing_loc.credential_name == mapping.secondary_credential_name
        ):
            logger.debug("External location unchanged, skipping", name=name)
            return "skipped"

        ws.external_locations.update(
            name=name,
            url=mapping.secondary_url,
            credential_name=mapping.secondary_credential_name,
            comment=f"DR sync from primary location: {mapping.primary_location_name}",
        )
        logger.info("Updated external location", name=name, url=mapping.secondary_url)
        return "updated"
    else:
        ws.external_locations.create(
            name=name,
            url=mapping.secondary_url,
            credential_name=mapping.secondary_credential_name,
            comment=f"DR sync from primary location: {mapping.primary_location_name}",
            read_only=False,
            skip_validation=False,
        )
        logger.info("Created external location", name=name, url=mapping.secondary_url)
        return "created"


def sync_external_locations(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    correlation_id: Optional[str] = None,
) -> SyncReport:
    """
    Sync external locations from primary to secondary workspace.

    Args:
        primary_ws: Primary workspace client (source).
        secondary_ws: Secondary workspace client (target).
        correlation_id: Optional correlation ID for logging.

    Returns:
        SyncReport with sync results.
    """
    cid = correlation_id or new_correlation_id()
    report = SyncReport(component="external_locations")

    logger.info("Starting external location sync", correlation_id=cid)

    # Load mappings
    try:
        mappings = load_ext_location_mappings()
    except (FileNotFoundError, ValueError) as exc:
        msg = f"Failed to load external location mappings: {exc}"
        logger.error(msg)
        report.failed += 1
        report.errors.append(msg)
        return report

    # Get existing external locations in secondary
    try:
        existing_list = list(secondary_ws.external_locations.list())
        existing: Dict[str, ExternalLocationInfo] = {
            loc.name: loc for loc in existing_list if loc.name
        }
        logger.info("Fetched existing secondary external locations", count=len(existing))
    except Exception as exc:
        msg = f"Failed to list secondary external locations: {exc}"
        logger.error(msg)
        report.failed += len(mappings)
        report.errors.append(msg)
        return report

    # Process each mapping
    validation_failures: List[str] = []
    for mapping in mappings:
        try:
            action = _upsert_external_location(secondary_ws, mapping, existing)

            # Validate after creation or update
            if action in ("created", "updated"):
                valid = _validate_external_location(
                    secondary_ws, mapping.secondary_location_name
                )
                if not valid:
                    validation_failures.append(mapping.secondary_location_name)

            if action == "created":
                report.created += 1
            elif action == "updated":
                report.updated += 1
            else:
                report.skipped += 1
        except Exception as exc:
            msg = f"Failed to sync location '{mapping.secondary_location_name}': {exc}"
            logger.error(msg, location=mapping.secondary_location_name)
            report.failed += 1
            report.errors.append(msg)

    if validation_failures:
        logger.warning(
            "Some external locations failed validation",
            locations=validation_failures,
        )

    logger.info(
        "External location sync complete",
        correlation_id=cid,
        **{k: v for k, v in report.to_dict().items() if k != "errors"},
    )
    return report


# ---------------------------------------------------------------------------
# Combined entry point
# ---------------------------------------------------------------------------

def run_sync(step: Optional[str] = None) -> SyncReport:
    """
    Run credentials and/or external locations sync.

    Args:
        step: 'credentials', 'locations', or None for both.

    Returns:
        SyncReport summarising results.
    """
    from utils.logger import initialize_logging
    initialize_logging()

    correlation_id = new_correlation_id()
    logger.info("Starting creds and locs sync", step=step, correlation_id=correlation_id)

    client = DualWorkspaceClient.from_env()

    health = client.health_check()
    if not all(health.values()):
        unhealthy = [k for k, v in health.items() if not v]
        raise RuntimeError(f"Workspace health check failed for: {unhealthy}")

    combined = SyncReport(component="creds_and_locs")

    if step in (None, "credentials"):
        cred_report = sync_storage_credentials(
            client.primary, client.secondary, correlation_id
        )
        combined.created += cred_report.created
        combined.updated += cred_report.updated
        combined.skipped += cred_report.skipped
        combined.failed += cred_report.failed
        combined.errors.extend(cred_report.errors)

    if step in (None, "locations"):
        loc_report = sync_external_locations(
            client.primary, client.secondary, correlation_id
        )
        combined.created += loc_report.created
        combined.updated += loc_report.updated
        combined.skipped += loc_report.skipped
        combined.failed += loc_report.failed
        combined.errors.extend(loc_report.errors)

    return combined


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Sync storage credentials and external locations")
    parser.add_argument(
        "--step",
        choices=["credentials", "locations"],
        default=None,
        help="Sync only credentials or only locations (default: both)",
    )
    args = parser.parse_args()

    try:
        report = run_sync(step=args.step)
        print(f"Sync complete: {report.to_dict()}")
        sys.exit(0 if report.success else 1)
    except Exception as e:
        logger.error("Sync failed with unexpected error", error=str(e), exc_info=True)
        sys.exit(2)
