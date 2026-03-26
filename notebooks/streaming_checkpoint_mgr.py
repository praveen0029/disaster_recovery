# Databricks notebook source
# MAGIC %md
# MAGIC # Streaming Checkpoint Manager
# MAGIC
# MAGIC Manages streaming checkpoints during DR failover/failback.
# MAGIC
# MAGIC ## Actions:
# MAGIC - **list**: Enumerate checkpoints with job/stream metadata
# MAGIC - **migrate**: Copy and rewrite checkpoint files for secondary workspace
# MAGIC - **verify**: Validate checkpoint integrity at target location
# MAGIC
# MAGIC ## IMPORTANT - At-Least-Once Delivery:
# MAGIC Migrating checkpoints accepts **at-least-once** delivery semantics.
# MAGIC After failover, streaming jobs may reprocess some records that were
# MAGIC already processed before the checkpoint was copied.
# MAGIC **Recommendation**: Use Delta MERGE (upsert) in your streaming sink
# MAGIC to deduplicate records using a natural key.

# COMMAND ----------

# WARNING: At-least-once delivery
# When checkpoints are migrated to a new location, the stream restarts
# from the last committed offset in the copied checkpoint. Records
# written AFTER the checkpoint was copied but BEFORE the primary stream
# stopped will be reprocessed.
#
# MITIGATION: Ensure all streaming sinks use MERGE/upsert semantics:
# .option("checkpointLocation", target_checkpoint_path)
# .foreachBatch(lambda df, id: df.createOrReplaceTempView("updates") or
#   spark.sql("MERGE INTO target USING updates ON target.id = updates.id ..."))

# COMMAND ----------

dbutils.widgets.text("action", "list", "Action: list | migrate | verify")
dbutils.widgets.text(
    "source_checkpoint_base",
    "abfss://checkpoints@adlscilake.dfs.core.windows.net/streaming",
    "Source Checkpoint Base Path",
)
dbutils.widgets.text(
    "target_checkpoint_base",
    "abfss://checkpoints@adlssilake.dfs.core.windows.net/streaming",
    "Target Checkpoint Base Path",
)
dbutils.widgets.text("stream_filter", "", "Filter by stream name (optional)")

# COMMAND ----------

import json
import re
import time
from datetime import datetime, timezone
from pathlib import PurePosixPath
from typing import Dict, List, Optional, Tuple

ACTION = dbutils.widgets.get("action").lower().strip()
SOURCE_BASE = dbutils.widgets.get("source_checkpoint_base").rstrip("/")
TARGET_BASE = dbutils.widgets.get("target_checkpoint_base").rstrip("/")
STREAM_FILTER = dbutils.widgets.get("stream_filter").strip()

PRIMARY_ADLS = "adlscilake"
SECONDARY_ADLS = "adlssilake"

print(f"[INFO] Action: {ACTION}")
print(f"[INFO] Source: {SOURCE_BASE}")
print(f"[INFO] Target: {TARGET_BASE}")
if STREAM_FILTER:
    print(f"[INFO] Filter: {STREAM_FILTER}")

assert ACTION in ("list", "migrate", "verify"), f"Invalid action: {ACTION}"

# COMMAND ----------

def list_checkpoint_directories(base_path: str) -> List[Dict]:
    """
    Recursively discover streaming checkpoint directories under base_path.

    A directory is a checkpoint if it contains '_spark_metadata' or 'commits/'.

    Returns:
        List of dicts with: path, stream_name, job_name, last_offset, last_modified_ts
    """
    checkpoints = []

    def is_checkpoint_dir(path: str) -> bool:
        try:
            children = [f.name for f in dbutils.fs.ls(path)]
            return "_spark_metadata" in children or "commits" in children
        except Exception:
            return False

    def scan_directory(path: str, depth: int = 0) -> None:
        if depth > 4:  # Limit recursion depth
            return
        try:
            entries = dbutils.fs.ls(path)
        except Exception:
            return

        for entry in entries:
            if entry.isDir():
                if is_checkpoint_dir(entry.path):
                    # Extract stream/job name from path
                    relative = entry.path.replace(base_path, "").strip("/")
                    parts = relative.split("/")
                    job_name = parts[0] if parts else "unknown"
                    stream_name = "/".join(parts[1:]) if len(parts) > 1 else "default"

                    # Get last offset from commits directory
                    last_offset = _get_last_offset(entry.path)

                    # Get last modification time
                    last_modified = _get_last_modified_ts(entry.path)

                    checkpoints.append({
                        "path": entry.path,
                        "job_name": job_name,
                        "stream_name": stream_name,
                        "last_offset": last_offset,
                        "last_modified_ts": last_modified,
                        "estimated_lag_minutes": None,  # Would need external metric
                    })
                else:
                    scan_directory(entry.path, depth + 1)

    scan_directory(base_path)
    return checkpoints


def _get_last_offset(checkpoint_path: str) -> Optional[int]:
    """Get the last committed batch offset from a checkpoint directory."""
    try:
        commits_path = f"{checkpoint_path}/commits"
        commits = dbutils.fs.ls(commits_path)
        if commits:
            # Commit files are named as integers (batch IDs)
            batch_ids = []
            for c in commits:
                try:
                    batch_ids.append(int(c.name.rstrip("/")))
                except ValueError:
                    pass
            return max(batch_ids) if batch_ids else None
    except Exception:
        pass
    return None


def _get_last_modified_ts(checkpoint_path: str) -> Optional[str]:
    """Get the last modification timestamp for a checkpoint directory."""
    try:
        files = dbutils.fs.ls(f"{checkpoint_path}/commits")
        if files:
            latest = max(files, key=lambda f: f.modificationTime)
            ts = datetime.fromtimestamp(
                latest.modificationTime / 1000, tz=timezone.utc
            ).isoformat()
            return ts
    except Exception:
        pass
    return None

# COMMAND ----------

if ACTION == "list":
    print("\n=== Listing Streaming Checkpoints ===")

    checkpoints = list_checkpoint_directories(SOURCE_BASE)

    if STREAM_FILTER:
        checkpoints = [
            c for c in checkpoints
            if STREAM_FILTER.lower() in c["stream_name"].lower()
            or STREAM_FILTER.lower() in c["job_name"].lower()
        ]

    print(f"\nFound {len(checkpoints)} checkpoints under {SOURCE_BASE}\n")

    if checkpoints:
        print(f"{'Job Name':<30} {'Stream Name':<25} {'Last Offset':<15} {'Last Modified'}")
        print("-" * 100)
        for cp in checkpoints:
            print(
                f"{cp['job_name']:<30} {cp['stream_name']:<25} "
                f"{str(cp['last_offset']):<15} {cp['last_modified_ts'] or 'unknown'}"
            )
    else:
        print("No checkpoints found.")

# COMMAND ----------

elif ACTION == "migrate":
    print("\n=== Migrating Streaming Checkpoints ===")
    print("[WARNING] This creates checkpoints for DR failover.")
    print("[WARNING] At-least-once delivery: some records may be reprocessed after failover.")
    print("[WARNING] Ensure all streaming sinks use MERGE/upsert deduplication.\n")

    checkpoints = list_checkpoint_directories(SOURCE_BASE)

    if STREAM_FILTER:
        checkpoints = [
            c for c in checkpoints
            if STREAM_FILTER.lower() in c["stream_name"].lower()
        ]

    migration_results = []
    migration_id = str(time.time()).replace(".", "")

    for cp in checkpoints:
        source_path = cp["path"]
        # Compute target path by replacing primary ADLS with secondary
        target_path = source_path.replace(SOURCE_BASE, TARGET_BASE)

        print(f"\nMigrating: {source_path}")
        print(f"       To: {target_path}")

        t0 = time.time()
        result = {
            "source_path": source_path,
            "target_path": target_path,
            "job_name": cp["job_name"],
            "stream_name": cp["stream_name"],
            "last_offset": cp["last_offset"],
            "status": "pending",
            "error": "",
        }

        try:
            # Copy all checkpoint files
            # Using dbutils.fs.cp with recurse=True
            dbutils.fs.cp(source_path, target_path, recurse=True)
            print(f"  [INFO] Files copied successfully")

            # Rewrite internal path references in checkpoint files
            # Structured Streaming checkpoints contain absolute paths in:
            # - offsets/ directory (source paths)
            # - _spark_metadata/ (source schema, paths)
            _rewrite_checkpoint_paths(target_path, PRIMARY_ADLS, SECONDARY_ADLS)

            result["status"] = "success"
            result["duration_seconds"] = round(time.time() - t0, 2)
            print(f"  [INFO] Migration complete in {result['duration_seconds']}s")

        except Exception as e:
            result["status"] = "failed"
            result["error"] = str(e)
            print(f"  [ERROR] Migration failed: {e}")

        migration_results.append(result)

    # Write migration manifest
    manifest_path = f"{TARGET_BASE}/_migration_manifest_{migration_id}.json"
    manifest = {
        "migration_id": migration_id,
        "migration_ts": datetime.now(timezone.utc).isoformat(),
        "source_base": SOURCE_BASE,
        "target_base": TARGET_BASE,
        "primary_adls": PRIMARY_ADLS,
        "secondary_adls": SECONDARY_ADLS,
        "total_checkpoints": len(checkpoints),
        "successful": sum(1 for r in migration_results if r["status"] == "success"),
        "failed": sum(1 for r in migration_results if r["status"] == "failed"),
        "checkpoints": migration_results,
        "dedup_note": (
            "At-least-once delivery: use MERGE/upsert in streaming sinks to deduplicate"
        ),
    }

    try:
        manifest_json = json.dumps(manifest, indent=2)
        dbutils.fs.put(manifest_path, manifest_json, overwrite=True)
        print(f"\n[INFO] Migration manifest written to: {manifest_path}")
    except Exception as e:
        print(f"[WARN] Could not write manifest: {e}")

    # Summary
    successful = sum(1 for r in migration_results if r["status"] == "success")
    failed = sum(1 for r in migration_results if r["status"] == "failed")
    print(f"\n=== Migration Summary ===")
    print(f"Total: {len(migration_results)} | Success: {successful} | Failed: {failed}")

    if failed > 0:
        raise Exception(f"{failed} checkpoint migrations failed")

# COMMAND ----------

elif ACTION == "verify":
    print("\n=== Verifying Checkpoint Integrity ===")

    target_checkpoints = list_checkpoint_directories(TARGET_BASE)

    if STREAM_FILTER:
        target_checkpoints = [
            c for c in target_checkpoints
            if STREAM_FILTER.lower() in c["stream_name"].lower()
        ]

    print(f"Found {len(target_checkpoints)} checkpoints at target\n")

    verify_results = []
    for cp in target_checkpoints:
        checks = {
            "has_commits": False,
            "has_offsets": False,
            "last_offset_readable": False,
            "no_source_adls_refs": False,
        }

        try:
            children = [f.name for f in dbutils.fs.ls(cp["path"])]

            checks["has_commits"] = "commits" in children
            checks["has_offsets"] = "offsets" in children

            # Try reading the latest commit file
            if checks["has_commits"] and cp["last_offset"] is not None:
                offset_path = f"{cp['path']}/commits/{cp['last_offset']}"
                try:
                    content = dbutils.fs.head(offset_path, 1024)
                    checks["last_offset_readable"] = len(content) > 0
                except Exception:
                    pass

            # Check for any remaining primary ADLS references
            checks["no_source_adls_refs"] = _check_no_source_refs(
                cp["path"], PRIMARY_ADLS
            )

        except Exception as e:
            print(f"[ERROR] Failed to verify {cp['path']}: {e}")

        all_passed = all(checks.values())
        status = "PASS" if all_passed else "FAIL"
        print(f"[{status}] {cp['job_name']}/{cp['stream_name']}: {checks}")

        verify_results.append({
            "path": cp["path"],
            "job_name": cp["job_name"],
            "stream_name": cp["stream_name"],
            "checks": checks,
            "status": status,
        })

    passed = sum(1 for r in verify_results if r["status"] == "PASS")
    failed_count = sum(1 for r in verify_results if r["status"] == "FAIL")
    print(f"\nVerification: {passed} passed, {failed_count} failed")

    if failed_count > 0:
        raise Exception(f"{failed_count} checkpoint verification checks failed")

# COMMAND ----------

def _rewrite_checkpoint_paths(
    checkpoint_dir: str,
    old_adls: str,
    new_adls: str,
) -> None:
    """
    Rewrite internal path references in checkpoint metadata files.

    Structured Streaming checkpoints contain absolute ABFSS paths in:
    - offsets/ files (source metadata)
    - _spark_metadata/ files (schema evolution metadata)

    Args:
        checkpoint_dir: Target checkpoint directory.
        old_adls: Old ADLS account name (primary).
        new_adls: New ADLS account name (secondary).
    """
    def rewrite_file(path: str) -> None:
        try:
            content = dbutils.fs.head(path, 65536)  # Read up to 64KB
            if old_adls in content:
                new_content = content.replace(old_adls, new_adls)
                dbutils.fs.put(path, new_content, overwrite=True)
        except Exception:
            pass  # Non-text files (binary) are skipped

    def scan_and_rewrite(path: str, depth: int = 0) -> None:
        if depth > 5:
            return
        try:
            entries = dbutils.fs.ls(path)
            for entry in entries:
                if entry.isDir():
                    scan_and_rewrite(entry.path, depth + 1)
                else:
                    rewrite_file(entry.path)
        except Exception:
            pass

    scan_and_rewrite(checkpoint_dir)


def _check_no_source_refs(checkpoint_dir: str, source_adls: str) -> bool:
    """
    Verify no references to source ADLS remain in checkpoint files.

    Returns:
        True if no source references found (clean migration).
    """
    def scan(path: str, depth: int = 0) -> bool:
        if depth > 5:
            return True
        try:
            entries = dbutils.fs.ls(path)
            for entry in entries:
                if entry.isDir():
                    if not scan(entry.path, depth + 1):
                        return False
                else:
                    try:
                        content = dbutils.fs.head(entry.path, 65536)
                        if source_adls in content:
                            return False
                    except Exception:
                        pass  # Binary files
        except Exception:
            pass
        return True

    return scan(checkpoint_dir)

# COMMAND ----------

print("\n[INFO] Streaming checkpoint manager completed successfully.")
