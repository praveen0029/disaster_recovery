"""
Sync Unity Catalog registered MLflow models from primary to secondary workspace.

Syncs:
- Registered model definitions
- Model version metadata (NOT artifacts - those require separate replication)
- Model aliases
- Model tags

Note: MLflow experiment runs and artifacts are NOT synced by this module.
Those require Azure Blob Storage geo-replication or MLflow export/import tools.
"""

from __future__ import annotations

import sys
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from databricks.sdk import WorkspaceClient

from utils.logger import get_logger, new_correlation_id
from utils.retry import exponential_backoff_retry
from utils.workspace_client import DualWorkspaceClient

logger = get_logger("sync_uc_models")


@dataclass
class SyncReport:
    component: str = "sync_uc_models"
    models_created: int = 0
    models_skipped: int = 0
    models_failed: int = 0
    versions_created: int = 0
    versions_skipped: int = 0
    versions_failed: int = 0
    aliases_synced: int = 0
    errors: List[str] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return self.models_failed == 0 and self.versions_failed == 0

    def to_dict(self) -> dict:
        return {
            "component": self.component,
            "models_created": self.models_created,
            "models_skipped": self.models_skipped,
            "models_failed": self.models_failed,
            "versions_created": self.versions_created,
            "versions_skipped": self.versions_skipped,
            "versions_failed": self.versions_failed,
            "aliases_synced": self.aliases_synced,
            "success": self.success,
            "error_count": len(self.errors),
        }


@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _ensure_registered_model(
    secondary_ws: WorkspaceClient,
    model_name: str,
    description: Optional[str],
    tags: dict,
    existing_names: set,
) -> str:
    """
    Create a registered model in secondary if it does not exist.

    Args:
        secondary_ws: Target workspace client.
        model_name: Full Unity Catalog model name (catalog.schema.model).
        description: Model description.
        tags: Model tags dict.
        existing_names: Set of model names already in secondary.

    Returns:
        'created' | 'skipped'
    """
    if model_name in existing_names:
        logger.debug("Registered model already exists in secondary", model=model_name)
        return "skipped"

    secondary_ws.model_registry.create_model(name=model_name, description=description or "")

    # Apply tags
    for tag_key, tag_value in tags.items():
        try:
            secondary_ws.model_registry.set_model_tag(
                name=model_name,
                key=tag_key,
                value=str(tag_value),
            )
        except Exception as exc:
            logger.warning(
                "Failed to set model tag",
                model=model_name,
                tag=tag_key,
                error=str(exc),
            )

    logger.info("Created registered model in secondary", model=model_name)
    return "created"


@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _sync_model_versions(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    model_name: str,
    report: SyncReport,
) -> None:
    """
    Sync version metadata for a registered model.

    NOTE: This syncs METADATA ONLY. MLflow model artifacts (the actual model files)
    must be replicated separately via Azure Storage geo-replication or MLflow CLI.

    Args:
        primary_ws: Primary workspace client.
        secondary_ws: Secondary workspace client.
        model_name: Fully-qualified registered model name.
        report: SyncReport to update with results.
    """
    try:
        primary_versions = list(primary_ws.model_registry.list_model_versions(model_name))
    except Exception as exc:
        logger.warning(
            "Failed to list model versions from primary",
            model=model_name,
            error=str(exc),
        )
        return

    if not primary_versions:
        return

    # Get existing versions in secondary
    try:
        secondary_versions = {
            v.version: v
            for v in secondary_ws.model_registry.list_model_versions(model_name)
        }
    except Exception:
        secondary_versions = {}

    for version in primary_versions:
        v_num = version.version
        if v_num in secondary_versions:
            report.versions_skipped += 1
            continue

        # We can only register the version metadata, not the actual artifacts
        # Actual artifact source would need to reference the secondary ADLS path
        logger.warning(
            "Model version artifacts NOT copied - only metadata synced. "
            "Ensure artifacts are replicated via Azure Storage geo-replication.",
            model=model_name,
            version=v_num,
        )

        try:
            # Register version with secondary artifact path
            # The source is the artifact URI - must be remapped to secondary ADLS
            source = version.source or ""
            primary_adls = "adlscilake"
            secondary_adls = "adlssilake"
            secondary_source = source.replace(primary_adls, secondary_adls)

            secondary_ws.model_registry.create_model_version(
                name=model_name,
                source=secondary_source,
                description=version.description or "",
            )

            # Sync version tags
            for tag in (version.tags or []):
                try:
                    secondary_ws.model_registry.set_model_version_tag(
                        name=model_name,
                        version=v_num,
                        key=tag.key,
                        value=tag.value or "",
                    )
                except Exception:
                    pass

            report.versions_created += 1
            logger.info(
                "Created model version metadata in secondary",
                model=model_name,
                version=v_num,
            )
        except Exception as exc:
            msg = f"Failed to create version {v_num} for model '{model_name}': {exc}"
            logger.error(msg)
            report.versions_failed += 1
            report.errors.append(msg)


@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _sync_model_aliases(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    model_name: str,
    report: SyncReport,
) -> None:
    """
    Sync model aliases (e.g., 'champion', 'challenger') from primary to secondary.

    Args:
        primary_ws: Primary workspace client.
        secondary_ws: Secondary workspace client.
        model_name: Fully-qualified registered model name.
        report: SyncReport to update.
    """
    try:
        # Get model details which includes aliases
        primary_model = primary_ws.model_registry.get_model(name=model_name)
        aliases = primary_model.aliases or []
    except Exception as exc:
        logger.debug("Could not get model aliases", model=model_name, error=str(exc))
        return

    for alias in aliases:
        try:
            secondary_ws.model_registry.set_alias(
                name=model_name,
                alias=alias.alias,
                version=alias.version,
            )
            report.aliases_synced += 1
            logger.debug(
                "Synced model alias",
                model=model_name,
                alias=alias.alias,
                version=alias.version,
            )
        except Exception as exc:
            logger.warning(
                "Failed to sync model alias",
                model=model_name,
                alias=alias.alias,
                error=str(exc),
            )


def sync_uc_models(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    correlation_id: Optional[str] = None,
) -> SyncReport:
    """
    Sync all Unity Catalog registered models from primary to secondary.

    Args:
        primary_ws: Primary workspace client (source).
        secondary_ws: Secondary workspace client (target).
        correlation_id: Optional correlation ID for logging.

    Returns:
        SyncReport with results.
    """
    cid = correlation_id or new_correlation_id()
    report = SyncReport()

    logger.info("Starting UC model sync", correlation_id=cid)

    logger.warning(
        "UC Model sync: Only metadata is synced. "
        "Artifact files require separate geo-replication of Azure Blob Storage. "
        "MLflow experiment runs and their artifacts are NOT replicated by this module.",
    )

    # List all registered models in primary
    try:
        primary_models = list(primary_ws.model_registry.list_models())
        logger.info("Found registered models in primary", count=len(primary_models))
    except Exception as exc:
        msg = f"Failed to list registered models from primary: {exc}"
        logger.error(msg)
        report.models_failed += 1
        report.errors.append(msg)
        return report

    if not primary_models:
        logger.info("No registered models to sync")
        return report

    # Get existing models in secondary
    try:
        existing_names = {
            m.name for m in secondary_ws.model_registry.list_models() if m.name
        }
    except Exception as exc:
        logger.warning("Failed to list secondary models", error=str(exc))
        existing_names = set()

    # Sync each model
    for model in primary_models:
        if not model.name:
            continue

        # Build tags dict
        tags: Dict[str, str] = {t.key: t.value or "" for t in (model.tags or [])}

        try:
            action = _ensure_registered_model(
                secondary_ws=secondary_ws,
                model_name=model.name,
                description=model.description,
                tags=tags,
                existing_names=existing_names,
            )

            if action == "created":
                report.models_created += 1
            else:
                report.models_skipped += 1

        except Exception as exc:
            msg = f"Failed to sync model '{model.name}': {exc}"
            logger.error(msg)
            report.models_failed += 1
            report.errors.append(msg)
            continue

        # Sync model version metadata
        _sync_model_versions(primary_ws, secondary_ws, model.name, report)

        # Sync aliases
        _sync_model_aliases(primary_ws, secondary_ws, model.name, report)

    logger.info(
        "UC model sync complete",
        correlation_id=cid,
        **{k: v for k, v in report.to_dict().items() if k != "errors"},
    )
    return report


def run_sync(correlation_id: Optional[str] = None) -> SyncReport:
    """Entry point for UC model sync."""
    from utils.logger import initialize_logging
    initialize_logging()

    cid = correlation_id or new_correlation_id()
    client = DualWorkspaceClient.from_env()

    health = client.health_check()
    if not all(health.values()):
        unhealthy = [k for k, v in health.items() if not v]
        raise RuntimeError(f"Workspace health check failed for: {unhealthy}")

    return sync_uc_models(client.primary, client.secondary, cid)


if __name__ == "__main__":
    from utils.logger import initialize_logging
    initialize_logging()

    try:
        report = run_sync()
        print(f"UC model sync complete: {report.to_dict()}")
        sys.exit(0 if report.success else 1)
    except Exception as e:
        logger.error("UC model sync failed", error=str(e), exc_info=True)
        sys.exit(2)
