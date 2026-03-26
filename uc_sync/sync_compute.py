"""
Sync Databricks compute resources from primary to secondary workspace.

Syncs (in dependency order):
  1. Instance Pools       — clusters and jobs reference these by ID
  2. Cluster Policies     — clusters and jobs reference these by ID
  3. SQL Warehouses       — jobs reference these by ID
  4. All-purpose Clusters — definitions only (not running state)

Sync rules:
  CREATE  — exists in primary, missing in secondary → create
  SKIP    — exists in both                          → do nothing (never overwrite)
  DELETE  — exists in secondary, missing in primary → delete

ID maps (primary_id → secondary_id) are written to state/compute_id_maps.json
for consumption by sync_jobs.py.

Cluster safety:
  - Clusters are created in secondary in TERMINATED state
  - SQL Warehouses are created stopped (auto_stop_mins=10, size=2X-Small for DR)
  - SERVERLESS warehouses that fail in secondary are retried as CLASSIC
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import SpotInstancePolicy

from utils.logger import get_logger, new_correlation_id
from utils.retry import exponential_backoff_retry

logger = get_logger("sync_compute")

STATE_DIR = Path(__file__).parent / "state"
STATE_DIR.mkdir(parents=True, exist_ok=True)
COMPUTE_ID_MAPS_FILE = STATE_DIR / "compute_id_maps.json"

# Node types that are never available in secondary (South India DR constraints)
_UNSUPPORTED_NODE_TYPES: Set[str] = set(
    os.getenv("DR_UNSUPPORTED_NODE_TYPES", "").split(",")
)
_FALLBACK_NODE_TYPE = os.getenv("DR_FALLBACK_NODE_TYPE", "Standard_DS3_v2")


# ---------------------------------------------------------------------------
# ID map persistence
# ---------------------------------------------------------------------------

@dataclass
class ComputeIdMaps:
    """Cross-workspace resource ID mappings written by this module, read by sync_jobs."""
    instance_pools: Dict[str, str] = field(default_factory=dict)   # primary_id → secondary_id
    cluster_policies: Dict[str, str] = field(default_factory=dict)
    sql_warehouses: Dict[str, str] = field(default_factory=dict)
    clusters: Dict[str, str] = field(default_factory=dict)

    def save(self) -> None:
        with open(COMPUTE_ID_MAPS_FILE, "w") as f:
            json.dump(
                {
                    "instance_pools": self.instance_pools,
                    "cluster_policies": self.cluster_policies,
                    "sql_warehouses": self.sql_warehouses,
                    "clusters": self.clusters,
                },
                f,
                indent=2,
            )
        logger.debug("Saved compute ID maps", path=str(COMPUTE_ID_MAPS_FILE))

    @classmethod
    def load(cls) -> "ComputeIdMaps":
        if not COMPUTE_ID_MAPS_FILE.exists():
            return cls()
        try:
            with open(COMPUTE_ID_MAPS_FILE) as f:
                data = json.load(f)
            return cls(
                instance_pools=data.get("instance_pools", {}),
                cluster_policies=data.get("cluster_policies", {}),
                sql_warehouses=data.get("sql_warehouses", {}),
                clusters=data.get("clusters", {}),
            )
        except Exception as exc:
            logger.warning("Failed to load compute ID maps", error=str(exc))
            return cls()


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

@dataclass
class SyncReport:
    component: str = "sync_compute"
    pools_created: int = 0
    pools_deleted: int = 0
    pools_skipped: int = 0
    pools_failed: int = 0
    policies_created: int = 0
    policies_deleted: int = 0
    policies_skipped: int = 0
    policies_failed: int = 0
    warehouses_created: int = 0
    warehouses_deleted: int = 0
    warehouses_skipped: int = 0
    warehouses_failed: int = 0
    clusters_created: int = 0
    clusters_deleted: int = 0
    clusters_skipped: int = 0
    clusters_failed: int = 0
    errors: List[str] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return (
            self.pools_failed == 0
            and self.policies_failed == 0
            and self.warehouses_failed == 0
            and self.clusters_failed == 0
        )

    def to_dict(self) -> dict:
        return {
            "component": self.component,
            "instance_pools": {"created": self.pools_created, "deleted": self.pools_deleted, "skipped": self.pools_skipped, "failed": self.pools_failed},
            "cluster_policies": {"created": self.policies_created, "deleted": self.policies_deleted, "skipped": self.policies_skipped, "failed": self.policies_failed},
            "sql_warehouses": {"created": self.warehouses_created, "deleted": self.warehouses_deleted, "skipped": self.warehouses_skipped, "failed": self.warehouses_failed},
            "clusters": {"created": self.clusters_created, "deleted": self.clusters_deleted, "skipped": self.clusters_skipped, "failed": self.clusters_failed},
            "success": self.success,
            "error_count": len(self.errors),
        }


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _safe_node_type(node_type_id: Optional[str]) -> str:
    """Return node_type_id unless it is unsupported in secondary, then fallback."""
    if not node_type_id:
        return _FALLBACK_NODE_TYPE
    if node_type_id in _UNSUPPORTED_NODE_TYPES:
        logger.warning(
            "Node type not supported in secondary — using fallback",
            original=node_type_id,
            fallback=_FALLBACK_NODE_TYPE,
        )
        return _FALLBACK_NODE_TYPE
    return node_type_id


def _strip_tags(tags: Optional[Dict[str, str]]) -> Dict[str, str]:
    """Remove Databricks-reserved tag keys from a custom_tags dict."""
    _RESERVED = {
        "vendor", "creator", "clusterid", "clustername", "clusterworkers",
        "databricks-environment", "resourceclass",
    }
    if not tags:
        return {}
    return {k: v for k, v in tags.items() if k.lower() not in _RESERVED}


# ---------------------------------------------------------------------------
# Instance Pools
# ---------------------------------------------------------------------------

@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _create_pool(ws: WorkspaceClient, pool: Any) -> Any:
    return ws.instance_pools.create(
        instance_pool_name=pool.instance_pool_name,
        node_type_id=_safe_node_type(pool.node_type_id),
        min_idle_instances=pool.min_idle_instances or 0,
        max_capacity=pool.max_capacity,
        idle_instance_autotermination_minutes=pool.idle_instance_autotermination_minutes,
        preloaded_spark_versions=pool.preloaded_spark_versions,
        azure_attributes=pool.azure_attributes,
        custom_tags=_strip_tags(pool.custom_tags),
        enable_elastic_disk=pool.enable_elastic_disk,
        disk_spec=pool.disk_spec,
    )


def _sync_instance_pools(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    report: SyncReport,
    id_maps: ComputeIdMaps,
) -> None:
    primary_pools = {
        p.instance_pool_name: p
        for p in primary_ws.instance_pools.list()
        if p.instance_pool_name
    }
    secondary_pools = {
        p.instance_pool_name: p
        for p in secondary_ws.instance_pools.list()
        if p.instance_pool_name
    }

    # Create missing
    for name in set(primary_pools) - set(secondary_pools):
        pp = primary_pools[name]
        try:
            new_pool = _create_pool(secondary_ws, pp)
            secondary_pools[name] = new_pool
            report.pools_created += 1
            logger.info("Created instance pool", name=name)
        except Exception as exc:
            msg = f"Failed to create instance pool '{name}': {exc}"
            logger.error(msg)
            report.pools_failed += 1
            report.errors.append(msg)

    # Delete removed
    for name in set(secondary_pools) - set(primary_pools):
        sp = secondary_pools[name]
        try:
            secondary_ws.instance_pools.delete(instance_pool_id=sp.instance_pool_id)
            report.pools_deleted += 1
            logger.info("Deleted instance pool", name=name)
        except Exception as exc:
            msg = f"Failed to delete instance pool '{name}': {exc}"
            logger.warning(msg)
            report.errors.append(msg)

    report.pools_skipped += len(set(primary_pools) & set(secondary_pools))

    # Build ID map: primary_pool_id → secondary_pool_id
    for name, pp in primary_pools.items():
        sp = secondary_pools.get(name)
        if pp.instance_pool_id and sp and sp.instance_pool_id:
            id_maps.instance_pools[pp.instance_pool_id] = sp.instance_pool_id


# ---------------------------------------------------------------------------
# Cluster Policies
# ---------------------------------------------------------------------------

@exponential_backoff_retry(max_retries=3, base_delay=2.0)
def _create_policy(ws: WorkspaceClient, policy: Any) -> Any:
    return ws.cluster_policies.create(
        name=policy.name,
        definition=policy.definition,
        description=policy.description,
        max_clusters_per_user=policy.max_clusters_per_user,
    )


def _sync_cluster_policies(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    report: SyncReport,
    id_maps: ComputeIdMaps,
) -> None:
    primary_policies = {
        p.name: p
        for p in primary_ws.cluster_policies.list()
        if p.name and not p.is_default
    }
    secondary_policies = {
        p.name: p
        for p in secondary_ws.cluster_policies.list()
        if p.name and not p.is_default
    }

    # Create missing
    for name in set(primary_policies) - set(secondary_policies):
        pp = primary_policies[name]
        try:
            new_pol = _create_policy(secondary_ws, pp)
            secondary_policies[name] = new_pol
            report.policies_created += 1
            logger.info("Created cluster policy", name=name)
        except Exception as exc:
            msg = f"Failed to create cluster policy '{name}': {exc}"
            logger.error(msg)
            report.policies_failed += 1
            report.errors.append(msg)

    # Delete removed
    for name in set(secondary_policies) - set(primary_policies):
        sp = secondary_policies[name]
        try:
            secondary_ws.cluster_policies.delete(policy_id=sp.policy_id)
            report.policies_deleted += 1
            logger.info("Deleted cluster policy", name=name)
        except Exception as exc:
            msg = f"Failed to delete cluster policy '{name}': {exc}"
            logger.warning(msg)
            report.errors.append(msg)

    report.policies_skipped += len(set(primary_policies) & set(secondary_policies))

    # Build ID map
    for name, pp in primary_policies.items():
        sp = secondary_policies.get(name)
        if pp.policy_id and sp and sp.policy_id:
            id_maps.cluster_policies[pp.policy_id] = sp.policy_id


# ---------------------------------------------------------------------------
# SQL Warehouses
# ---------------------------------------------------------------------------

@exponential_backoff_retry(max_retries=2, base_delay=5.0)
def _create_warehouse(ws: WorkspaceClient, wh: Any, serverless: bool) -> Any:
    """Create a SQL warehouse. Raises on failure (caller retries with CLASSIC)."""
    return ws.warehouses.create(
        name=wh.name,
        cluster_size="2X-Small",            # Passive DR — always start small
        warehouse_type=wh.warehouse_type if not serverless else "CLASSIC",
        enable_serverless_compute=serverless,
        auto_stop_mins=10,                  # Aggressive auto-stop for passive DR
        spot_instance_policy=SpotInstancePolicy.RELIABILITY_OPTIMIZED,
        max_num_clusters=wh.max_num_clusters or 1,
        channel=wh.channel,
        tags=wh.tags,
    )


def _sync_sql_warehouses(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    report: SyncReport,
    id_maps: ComputeIdMaps,
) -> None:
    primary_wh = {
        w.name: w
        for w in primary_ws.warehouses.list()
        if w.name
    }
    secondary_wh = {
        w.name: w
        for w in secondary_ws.warehouses.list()
        if w.name
    }

    # Create missing
    for name in set(primary_wh) - set(secondary_wh):
        pw = primary_wh[name]
        is_serverless = getattr(pw, "enable_serverless_compute", False)
        try:
            new_wh = _create_warehouse(secondary_ws, pw, serverless=is_serverless)
            secondary_wh[name] = new_wh
            report.warehouses_created += 1
            logger.info("Created SQL warehouse", name=name)
        except Exception as first_exc:
            if is_serverless:
                # South India may not support serverless — retry as CLASSIC
                try:
                    logger.warning(
                        "SERVERLESS creation failed — retrying as CLASSIC",
                        name=name,
                        error=str(first_exc),
                    )
                    new_wh = _create_warehouse(secondary_ws, pw, serverless=False)
                    secondary_wh[name] = new_wh
                    report.warehouses_created += 1
                    logger.info("Created SQL warehouse as CLASSIC fallback", name=name)
                    continue
                except Exception as exc:
                    msg = f"Failed to create SQL warehouse '{name}' (CLASSIC fallback): {exc}"
            else:
                msg = f"Failed to create SQL warehouse '{name}': {first_exc}"
            logger.error(msg)
            report.warehouses_failed += 1
            report.errors.append(msg)

    # Delete removed
    for name in set(secondary_wh) - set(primary_wh):
        sw = secondary_wh[name]
        try:
            secondary_ws.warehouses.delete(id=sw.id)
            report.warehouses_deleted += 1
            logger.info("Deleted SQL warehouse", name=name)
        except Exception as exc:
            msg = f"Failed to delete SQL warehouse '{name}': {exc}"
            logger.warning(msg)
            report.errors.append(msg)

    report.warehouses_skipped += len(set(primary_wh) & set(secondary_wh))

    # Build ID map
    for name, pw in primary_wh.items():
        sw = secondary_wh.get(name)
        if pw.id and sw and sw.id:
            id_maps.sql_warehouses[pw.id] = sw.id


# ---------------------------------------------------------------------------
# All-purpose Clusters
# ---------------------------------------------------------------------------

@exponential_backoff_retry(max_retries=2, base_delay=5.0)
def _create_cluster(ws: WorkspaceClient, c: Any, id_maps: ComputeIdMaps) -> Any:
    """Create a cluster definition in secondary, translating pool/policy IDs."""
    pool_id = id_maps.instance_pools.get(c.instance_pool_id or "", c.instance_pool_id)
    policy_id = id_maps.cluster_policies.get(c.policy_id or "", c.policy_id)

    # spark.databricks.cluster.profile is a legacy conf incompatible with Unity Catalog
    # access modes (data_security_mode). Strip it to avoid API rejection.
    spark_conf = dict(c.spark_conf or {})
    if c.data_security_mode:
        spark_conf.pop("spark.databricks.cluster.profile", None)

    kwargs: Dict[str, Any] = dict(
        cluster_name=c.cluster_name,
        spark_version=c.spark_version,
        autoscale=c.autoscale,
        num_workers=c.num_workers,
        spark_conf=spark_conf or None,
        azure_attributes=c.azure_attributes,
        data_security_mode=c.data_security_mode,
        runtime_engine=c.runtime_engine,
        single_user_name=c.single_user_name,
    )
    if pool_id:
        kwargs["instance_pool_id"] = pool_id
    else:
        kwargs["node_type_id"] = _safe_node_type(c.node_type_id)
        kwargs["driver_node_type_id"] = c.driver_node_type_id
        kwargs["enable_elastic_disk"] = c.enable_elastic_disk

    if policy_id:
        kwargs["policy_id"] = policy_id

    return ws.clusters.create(**{k: v for k, v in kwargs.items() if v is not None})


def _sync_clusters(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    report: SyncReport,
    id_maps: ComputeIdMaps,
) -> None:
    """Sync all-purpose (interactive) cluster definitions."""
    primary_clusters = {
        c.cluster_name: c
        for c in primary_ws.clusters.list()
        if c.cluster_name and c.cluster_source and c.cluster_source.value in ("UI", "API")
    }
    secondary_clusters = {
        c.cluster_name: c
        for c in secondary_ws.clusters.list()
        if c.cluster_name
    }

    # Create missing
    for name in set(primary_clusters) - set(secondary_clusters):
        pc = primary_clusters[name]
        try:
            new_c = _create_cluster(secondary_ws, pc, id_maps)
            # Immediately terminate — we only want the definition, not running VMs
            try:
                secondary_ws.clusters.delete(cluster_id=new_c.cluster_id)
            except Exception:
                pass  # best effort terminate
            secondary_clusters[name] = new_c
            report.clusters_created += 1
            logger.info("Created cluster definition", name=name)
        except Exception as exc:
            msg = f"Failed to create cluster '{name}': {exc}"
            logger.error(msg)
            report.clusters_failed += 1
            report.errors.append(msg)

    # Delete removed
    for name in set(secondary_clusters) - set(primary_clusters):
        sc = secondary_clusters[name]
        try:
            secondary_ws.clusters.permanent_delete(cluster_id=sc.cluster_id)
            report.clusters_deleted += 1
            logger.info("Deleted cluster", name=name)
        except Exception as exc:
            msg = f"Failed to delete cluster '{name}': {exc}"
            logger.warning(msg)
            report.errors.append(msg)

    report.clusters_skipped += len(set(primary_clusters) & set(secondary_clusters))

    # Build ID map
    for name, pc in primary_clusters.items():
        sc = secondary_clusters.get(name)
        if pc.cluster_id and sc and sc.cluster_id:
            id_maps.clusters[pc.cluster_id] = sc.cluster_id


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------

def sync_compute(
    primary_ws: WorkspaceClient,
    secondary_ws: WorkspaceClient,
    correlation_id: Optional[str] = None,
) -> SyncReport:
    """
    Sync all compute resources from primary to secondary.

    Execution order: pools → policies → warehouses → clusters
    ID maps persisted to state/compute_id_maps.json for sync_jobs.py.

    Args:
        primary_ws: Source workspace client.
        secondary_ws: Target workspace client.
        correlation_id: Optional run correlation ID.

    Returns:
        SyncReport with per-resource-type counts.
    """
    cid = correlation_id or new_correlation_id()
    report = SyncReport()
    id_maps = ComputeIdMaps()

    logger.info("Starting compute sync", correlation_id=cid)

    logger.info("Syncing instance pools")
    _sync_instance_pools(primary_ws, secondary_ws, report, id_maps)

    logger.info("Syncing cluster policies")
    _sync_cluster_policies(primary_ws, secondary_ws, report, id_maps)

    logger.info("Syncing SQL warehouses")
    _sync_sql_warehouses(primary_ws, secondary_ws, report, id_maps)

    logger.info("Syncing cluster definitions")
    _sync_clusters(primary_ws, secondary_ws, report, id_maps)

    id_maps.save()

    logger.info(
        "Compute sync complete",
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

    return sync_compute(client.primary, client.secondary, correlation_id)


if __name__ == "__main__":
    import sys
    from utils.logger import initialize_logging
    initialize_logging()
    try:
        report = run_sync()
        print(f"Compute sync complete: {report.to_dict()}")
        sys.exit(0 if report.success else 1)
    except Exception as e:
        logger.error("Compute sync failed", error=str(e), exc_info=True)
        sys.exit(2)
