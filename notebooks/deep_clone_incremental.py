# Databricks notebook source
# MAGIC %md
# MAGIC # Deep Clone Incremental - DR Sync
# MAGIC
# MAGIC Incrementally clones Delta tables from primary workspace to secondary (DR) workspace.
# MAGIC Tracks RPO per table in `_dr_control.clone_log`.
# MAGIC Fails the job if system RPO exceeds configured threshold.
# MAGIC
# MAGIC **Run in: PRIMARY workspace** (has source data)
# MAGIC **Target: SECONDARY workspace** (DR - receives clones via cross-workspace access)

# COMMAND ----------

# Widget parameters
dbutils.widgets.text("target_catalog", "bronze", "Target Catalog in Secondary")
dbutils.widgets.text("source_catalog", "bronze", "Source Catalog in Primary")
dbutils.widgets.text("parallelism", "10", "Number of Parallel Clone Threads")
dbutils.widgets.text("rpo_hours", "1", "RPO Threshold in Hours")
dbutils.widgets.text("dry_run", "false", "Dry Run (no changes)")

# COMMAND ----------

import json
import uuid
import time
from datetime import datetime, timezone, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, List, Optional, Tuple, NamedTuple
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType

# Read widgets
TARGET_CATALOG = dbutils.widgets.get("target_catalog")
SOURCE_CATALOG = dbutils.widgets.get("source_catalog")
PARALLELISM = int(dbutils.widgets.get("parallelism"))
RPO_HOURS = float(dbutils.widgets.get("rpo_hours"))
DRY_RUN = dbutils.widgets.get("dry_run").lower() == "true"
RUN_ID = str(uuid.uuid4())

DR_CONTROL_CATALOG = "_dr_control"
CLONE_LOG_TABLE = f"{DR_CONTROL_CATALOG}.default.clone_log"
CLONE_SUMMARY_TABLE = f"{DR_CONTROL_CATALOG}.default.clone_summary"

print(f"[INFO] Run ID: {RUN_ID}")
print(f"[INFO] Source catalog: {SOURCE_CATALOG}")
print(f"[INFO] Target catalog: {TARGET_CATALOG}")
print(f"[INFO] Parallelism: {PARALLELISM}")
print(f"[INFO] RPO threshold: {RPO_HOURS} hours")
print(f"[INFO] Dry run: {DRY_RUN}")

# COMMAND ----------

# Ensure control tables exist
spark.sql(f"CREATE CATALOG IF NOT EXISTS {DR_CONTROL_CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DR_CONTROL_CATALOG}.default")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CLONE_LOG_TABLE} (
    table_fqn       STRING NOT NULL,
    last_clone_ts   TIMESTAMP,
    rows_cloned     BIGINT,
    bytes_cloned    BIGINT,
    status          STRING,
    error_msg       STRING,
    run_id          STRING
)
USING DELTA
PARTITIONED BY (status)
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'delta.logRetentionDuration' = 'interval 90 days'
)
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CLONE_SUMMARY_TABLE} (
    run_id              STRING NOT NULL,
    start_ts            TIMESTAMP,
    end_ts              TIMESTAMP,
    tables_cloned       INT,
    tables_failed       INT,
    tables_skipped      INT,
    bytes_transferred   BIGINT,
    system_rpo_minutes  DOUBLE,
    status              STRING,
    catalog             STRING
)
USING DELTA
TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 90 days')
""")

print("[INFO] Control tables ready")

# COMMAND ----------

def get_tables_needing_clone(catalog: str, rpo_hours: float) -> List[Dict]:
    """
    Identify tables that need cloning.

    A table needs cloning if:
    - It has never been cloned (not in clone_log), OR
    - Its last_clone_ts is older than rpo_hours
    """
    rpo_threshold = datetime.now(timezone.utc) - timedelta(hours=rpo_hours)

    # Discover all tables in source catalog
    all_tables = []
    schemas = [row.databaseName for row in spark.sql(f"SHOW SCHEMAS IN {catalog}").collect()]

    for schema in schemas:
        if schema == "information_schema":
            continue
        try:
            tables = spark.sql(f"SHOW TABLES IN {catalog}.{schema}").collect()
            for t in tables:
                if not t.isTemporary:
                    # Check if it's a view
                    try:
                        details = spark.sql(
                            f"DESCRIBE DETAIL {catalog}.{schema}.{t.tableName}"
                        ).collect()
                        if details and details[0].format != "view":
                            all_tables.append({
                                "catalog": catalog,
                                "schema": schema,
                                "table": t.tableName,
                                "fqn": f"{catalog}.{schema}.{t.tableName}",
                            })
                    except Exception:
                        pass
        except Exception as e:
            print(f"[WARN] Could not list tables in {catalog}.{schema}: {e}")

    print(f"[INFO] Discovered {len(all_tables)} tables in {catalog}")

    # Query clone_log for last clone timestamps
    try:
        clone_log_df = spark.sql(f"""
            SELECT table_fqn, MAX(last_clone_ts) as last_ts
            FROM {CLONE_LOG_TABLE}
            WHERE status = 'success'
            GROUP BY table_fqn
        """)
        last_clone_map = {
            row.table_fqn: row.last_ts
            for row in clone_log_df.collect()
        }
    except Exception:
        last_clone_map = {}

    # Filter tables that need cloning
    tables_to_clone = []
    tables_skipped = 0

    for t in all_tables:
        fqn = t["fqn"]
        last_ts = last_clone_map.get(fqn)

        if last_ts is None:
            # Never cloned
            tables_to_clone.append(t)
        elif last_ts.replace(tzinfo=timezone.utc) < rpo_threshold:
            # Clone is stale
            tables_to_clone.append(t)
        else:
            tables_skipped += 1

    print(f"[INFO] Tables needing clone: {len(tables_to_clone)}, skipped (fresh): {tables_skipped}")
    return tables_to_clone

# COMMAND ----------

def deep_clone_table(
    source_fqn: str,
    target_fqn: str,
    run_id: str,
    dry_run: bool = False,
) -> Dict:
    """
    Execute DEEP CLONE for a single Delta table.

    Returns dict with: fqn, status, rows_cloned, bytes_cloned, error_msg, duration_seconds
    """
    start_time = time.time()
    result = {
        "fqn": target_fqn,
        "source_fqn": source_fqn,
        "status": "failed",
        "rows_cloned": 0,
        "bytes_cloned": 0,
        "error_msg": "",
        "duration_seconds": 0.0,
        "run_id": run_id,
    }

    try:
        if dry_run:
            print(f"[DRY RUN] Would clone: {source_fqn} -> {target_fqn}")
            result["status"] = "success"
            return result

        # Create target catalog/schema if needed
        parts = target_fqn.split(".")
        if len(parts) == 3:
            spark.sql(f"CREATE CATALOG IF NOT EXISTS {parts[0]}")
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS {parts[0]}.{parts[1]}")

        # Execute deep clone
        clone_result = spark.sql(f"""
            CREATE OR REPLACE TABLE {target_fqn}
            DEEP CLONE {source_fqn}
        """).collect()

        # Extract metrics from DEEP CLONE result
        if clone_result:
            row = clone_result[0]
            # Column names vary by Databricks runtime version
            for col in row.__fields__:
                val = getattr(row, col)
                if "num_output_rows" in col.lower() or "rows" in col.lower():
                    result["rows_cloned"] = int(val or 0)
                if "num_output_bytes" in col.lower() or "bytes" in col.lower():
                    result["bytes_cloned"] = int(val or 0)

        result["status"] = "success"
        print(f"[INFO] Cloned: {source_fqn} -> {target_fqn} "
              f"({result['rows_cloned']} rows, {result['bytes_cloned']} bytes)")

    except Exception as e:
        result["status"] = "failed"
        result["error_msg"] = str(e)[:500]
        print(f"[ERROR] Failed to clone {source_fqn}: {e}")

    result["duration_seconds"] = round(time.time() - start_time, 2)
    return result

# COMMAND ----------

def update_clone_log(results: List[Dict]) -> None:
    """Write clone results to the clone_log control table."""
    if not results or DRY_RUN:
        return

    ts = datetime.now(timezone.utc)

    rows = [
        (
            r["fqn"],
            ts,
            r["rows_cloned"],
            r["bytes_cloned"],
            r["status"],
            r["error_msg"],
            r["run_id"],
        )
        for r in results
    ]

    schema = StructType([
        StructField("table_fqn", StringType(), False),
        StructField("last_clone_ts", TimestampType(), True),
        StructField("rows_cloned", LongType(), True),
        StructField("bytes_cloned", LongType(), True),
        StructField("status", StringType(), True),
        StructField("error_msg", StringType(), True),
        StructField("run_id", StringType(), True),
    ])

    df = spark.createDataFrame(rows, schema)
    df.createOrReplaceTempView("_clone_results_tmp")

    spark.sql(f"""
        MERGE INTO {CLONE_LOG_TABLE} AS target
        USING _clone_results_tmp AS source
        ON target.table_fqn = source.table_fqn
        WHEN MATCHED THEN UPDATE SET
            last_clone_ts = source.last_clone_ts,
            rows_cloned   = source.rows_cloned,
            bytes_cloned  = source.bytes_cloned,
            status        = source.status,
            error_msg     = source.error_msg,
            run_id        = source.run_id
        WHEN NOT MATCHED THEN INSERT *
    """)

# COMMAND ----------

# Discover tables needing clone
start_ts = datetime.now(timezone.utc)
tables_to_clone = get_tables_needing_clone(SOURCE_CATALOG, RPO_HOURS)

if not tables_to_clone:
    print("[INFO] No tables need cloning - all within RPO window")
    dbutils.notebook.exit(json.dumps({
        "status": "success",
        "message": "No tables needed cloning",
        "system_rpo_minutes": 0.0,
    }))

# COMMAND ----------

# Execute clones in parallel using ThreadPoolExecutor
# Note: We use threading here since Spark SQL is called from within threads
# Each thread gets its own SQL session context

print(f"[INFO] Starting parallel clone of {len(tables_to_clone)} tables "
      f"with parallelism={PARALLELISM}")

all_results = []
failed_tables = []

with ThreadPoolExecutor(max_workers=PARALLELISM) as executor:
    future_to_table = {
        executor.submit(
            deep_clone_table,
            t["fqn"],  # source (primary)
            f"{TARGET_CATALOG}.{t['schema']}.{t['table']}",  # target (secondary catalog)
            RUN_ID,
            DRY_RUN,
        ): t
        for t in tables_to_clone
    }

    for future in as_completed(future_to_table):
        table = future_to_table[future]
        try:
            result = future.result()
            all_results.append(result)
            if result["status"] == "failed":
                failed_tables.append(result["fqn"])
        except Exception as exc:
            fqn = table["fqn"]
            print(f"[ERROR] Unexpected error cloning {fqn}: {exc}")
            all_results.append({
                "fqn": fqn,
                "status": "failed",
                "rows_cloned": 0,
                "bytes_cloned": 0,
                "error_msg": str(exc)[:500],
                "run_id": RUN_ID,
                "duration_seconds": 0.0,
            })
            failed_tables.append(fqn)

print(f"[INFO] Clone complete: {len(all_results)} total, "
      f"{len(failed_tables)} failed")

# COMMAND ----------

# Update clone_log with results
update_clone_log(all_results)
print("[INFO] Clone log updated")

# COMMAND ----------

# Compute system RPO = max age across ALL tables (including previously cloned ones)
try:
    rpo_df = spark.sql(f"""
        SELECT
            MAX(TIMESTAMPDIFF(MINUTE, last_clone_ts, CURRENT_TIMESTAMP())) AS max_age_minutes,
            MIN(last_clone_ts) AS oldest_clone,
            COUNT(*) AS total_tables,
            SUM(CASE WHEN status = 'success' THEN 1 ELSE 0 END) AS successful_clones
        FROM {CLONE_LOG_TABLE}
        WHERE status IN ('success')
    """)
    rpo_row = rpo_df.collect()[0]
    system_rpo_minutes = float(rpo_row.max_age_minutes or 0)
    print(f"[INFO] System RPO: {system_rpo_minutes:.1f} minutes "
          f"(threshold: {RPO_HOURS * 60:.0f} minutes)")
except Exception as e:
    print(f"[WARN] Could not compute system RPO: {e}")
    system_rpo_minutes = 0.0

# COMMAND ----------

# Write summary to clone_summary table
end_ts = datetime.now(timezone.utc)
tables_cloned_count = sum(1 for r in all_results if r["status"] == "success")
total_bytes = sum(r.get("bytes_cloned", 0) for r in all_results)
rpo_status = "VIOLATED" if system_rpo_minutes > RPO_HOURS * 60 else "COMPLIANT"

if not DRY_RUN:
    spark.sql(f"""
        INSERT INTO {CLONE_SUMMARY_TABLE} VALUES (
            '{RUN_ID}',
            TIMESTAMP '{start_ts.isoformat()}',
            TIMESTAMP '{end_ts.isoformat()}',
            {tables_cloned_count},
            {len(failed_tables)},
            {len(tables_to_clone) - len(all_results)},
            {total_bytes},
            {system_rpo_minutes},
            '{rpo_status}',
            '{TARGET_CATALOG}'
        )
    """)

print(f"[INFO] Summary: cloned={tables_cloned_count}, failed={len(failed_tables)}, "
      f"bytes={total_bytes}, system_rpo={system_rpo_minutes:.1f}min, status={rpo_status}")

# COMMAND ----------

# Check RPO threshold - fail the job if violated
rpo_threshold_minutes = RPO_HOURS * 60
if system_rpo_minutes > rpo_threshold_minutes:
    error_msg = (
        f"RPO VIOLATION: System RPO is {system_rpo_minutes:.1f} minutes, "
        f"exceeding threshold of {rpo_threshold_minutes:.0f} minutes. "
        f"Failed tables: {failed_tables[:5]}"
    )
    print(f"[CRITICAL] {error_msg}")
    raise Exception(error_msg)

if failed_tables:
    error_msg = (
        f"{len(failed_tables)} tables failed to clone: "
        f"{failed_tables[:10]}{'...' if len(failed_tables) > 10 else ''}"
    )
    print(f"[ERROR] {error_msg}")
    raise Exception(error_msg)

# COMMAND ----------

# Return success summary
result = {
    "run_id": RUN_ID,
    "status": "success",
    "tables_cloned": tables_cloned_count,
    "tables_failed": len(failed_tables),
    "bytes_transferred": total_bytes,
    "system_rpo_minutes": system_rpo_minutes,
    "rpo_status": rpo_status,
    "catalog": TARGET_CATALOG,
}

print(f"[SUCCESS] Deep clone incremental complete: {json.dumps(result, indent=2)}")
dbutils.notebook.exit(json.dumps(result))
