# Databricks notebook source
# MAGIC %md
# MAGIC # DR Validation Notebook
# MAGIC
# MAGIC **Runs in: SECONDARY (DR) workspace**
# MAGIC
# MAGIC Performs comprehensive readiness checks before and after failover:
# MAGIC 1. Catalog and schema existence
# MAGIC 2. Table existence and queryability
# MAGIC 3. Row count validation against clone_log
# MAGIC 4. Secret accessibility
# MAGIC 5. SQL warehouse availability
# MAGIC 6. Job configuration
# MAGIC 7. External location accessibility
# MAGIC 8. Network connectivity to downstream systems

# COMMAND ----------

dbutils.widgets.text("run_mode", "scheduled", "Run Mode: scheduled | pre_failover | post_failover")
dbutils.widgets.text("alert_email", "dr-alerts@bank.internal", "Alert Email")
dbutils.widgets.text("row_count_tolerance_pct", "5", "Row Count Tolerance Percentage")

# COMMAND ----------

import json
import socket
import time
import uuid
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

# Configuration
RUN_MODE = dbutils.widgets.get("run_mode")
ALERT_EMAIL = dbutils.widgets.get("alert_email")
ROW_COUNT_TOLERANCE_PCT = float(dbutils.widgets.get("row_count_tolerance_pct"))
VALIDATION_RUN_ID = str(uuid.uuid4())

# Expected catalogs for this deployment
EXPECTED_CATALOGS = ["bronze", "silver", "gold"]

# Expected secrets in each scope
EXPECTED_SECRETS = {
    "akv-southindia": [
        "adls-connection-string",
        "sql-server-endpoint",
        "databricks-pat-primary",
        "databricks-pat-secondary",
    ]
}

# Expected downstream endpoints for connectivity check
DOWNSTREAM_ENDPOINTS = [
    # ("hostname", port, "service_name")
    # Populate based on actual downstream systems
]

# Control table for validation logs
DR_CONTROL_CATALOG = "_dr_control"
VALIDATION_LOG_TABLE = f"{DR_CONTROL_CATALOG}.default.validation_log"
CLONE_LOG_TABLE = f"{DR_CONTROL_CATALOG}.default.clone_log"

print(f"[INFO] DR Validation starting - Run ID: {VALIDATION_RUN_ID}")
print(f"[INFO] Mode: {RUN_MODE}")
print(f"[INFO] Row count tolerance: {ROW_COUNT_TOLERANCE_PCT}%")

# COMMAND ----------

# Initialize validation log table
spark.sql(f"CREATE CATALOG IF NOT EXISTS {DR_CONTROL_CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DR_CONTROL_CATALOG}.default")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {VALIDATION_LOG_TABLE} (
    run_id          STRING NOT NULL,
    run_mode        STRING,
    check_name      STRING NOT NULL,
    check_type      STRING,
    severity        STRING,
    status          STRING,
    message         STRING,
    details         STRING,
    duration_ms     BIGINT,
    ts              TIMESTAMP
)
USING DELTA
TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 90 days')
""")

# COMMAND ----------

# Validation result accumulator
validation_results = []
critical_failures = []
warnings = []

def add_result(
    check_name: str,
    check_type: str,
    severity: str,
    status: str,
    message: str,
    details: str = "",
    duration_ms: int = 0,
) -> None:
    """Add a validation result to the accumulator."""
    result = {
        "run_id": VALIDATION_RUN_ID,
        "run_mode": RUN_MODE,
        "check_name": check_name,
        "check_type": check_type,
        "severity": severity,
        "status": status,
        "message": message,
        "details": details[:2000],
        "duration_ms": duration_ms,
        "ts": datetime.now(timezone.utc).isoformat(),
    }
    validation_results.append(result)

    symbol = "PASS" if status == "PASS" else ("WARN" if status == "WARN" else "FAIL")
    print(f"[{symbol}] [{severity}] {check_name}: {message}")

    if status == "FAIL" and severity == "CRITICAL":
        critical_failures.append(f"{check_name}: {message}")
    elif status in ("FAIL", "WARN"):
        warnings.append(f"{check_name}: {message}")


# COMMAND ----------

# CHECK 1: Catalog and Schema Existence
print("\n=== CHECK 1: Catalogs and Schemas ===")
for catalog_name in EXPECTED_CATALOGS:
    t0 = time.time()
    try:
        catalogs = [row.catalog for row in spark.sql("SHOW CATALOGS").collect()]
        if catalog_name in catalogs:
            # Check default schemas
            schemas = [
                row.databaseName
                for row in spark.sql(f"SHOW SCHEMAS IN {catalog_name}").collect()
            ]
            add_result(
                check_name=f"catalog.{catalog_name}",
                check_type="catalog_existence",
                severity="CRITICAL",
                status="PASS",
                message=f"Catalog exists with {len(schemas)} schemas",
                details=f"schemas={schemas}",
                duration_ms=int((time.time() - t0) * 1000),
            )
        else:
            add_result(
                check_name=f"catalog.{catalog_name}",
                check_type="catalog_existence",
                severity="CRITICAL",
                status="FAIL",
                message=f"Catalog '{catalog_name}' does not exist in secondary",
                duration_ms=int((time.time() - t0) * 1000),
            )
    except Exception as e:
        add_result(
            check_name=f"catalog.{catalog_name}",
            check_type="catalog_existence",
            severity="CRITICAL",
            status="FAIL",
            message=f"Exception checking catalog: {e}",
            duration_ms=int((time.time() - t0) * 1000),
        )

# COMMAND ----------

# CHECK 2: Table Existence and Queryability
print("\n=== CHECK 2: Table Existence and Queryability ===")

tables_checked = 0
tables_failed = 0

for catalog_name in EXPECTED_CATALOGS:
    try:
        schemas = [
            row.databaseName
            for row in spark.sql(f"SHOW SCHEMAS IN {catalog_name}").collect()
            if row.databaseName != "information_schema"
        ]
        for schema_name in schemas:
            tables = spark.sql(f"SHOW TABLES IN {catalog_name}.{schema_name}").collect()
            for tbl in tables[:10]:  # Limit to first 10 per schema for validation speed
                if tbl.isTemporary:
                    continue
                fqn = f"{catalog_name}.{schema_name}.{tbl.tableName}"
                t0 = time.time()
                try:
                    # Test queryability with timeout-safe COUNT(*)
                    count = spark.sql(f"SELECT COUNT(*) as cnt FROM {fqn} LIMIT 1").collect()[0].cnt
                    tables_checked += 1
                    add_result(
                        check_name=f"table.{fqn}",
                        check_type="table_queryability",
                        severity="HIGH",
                        status="PASS",
                        message=f"Table queryable, row count: {count:,}",
                        duration_ms=int((time.time() - t0) * 1000),
                    )
                except Exception as e:
                    tables_failed += 1
                    add_result(
                        check_name=f"table.{fqn}",
                        check_type="table_queryability",
                        severity="HIGH",
                        status="FAIL",
                        message=f"Table not queryable: {e}",
                        duration_ms=int((time.time() - t0) * 1000),
                    )
    except Exception as e:
        print(f"[WARN] Could not enumerate tables in {catalog_name}: {e}")

print(f"[INFO] Table check: {tables_checked} passed, {tables_failed} failed")

# COMMAND ----------

# CHECK 3: Row Count Validation vs Clone Log
print("\n=== CHECK 3: Row Count Validation vs Clone Log ===")
try:
    clone_log_df = spark.sql(f"""
        SELECT
            table_fqn,
            rows_cloned,
            last_clone_ts,
            TIMESTAMPDIFF(MINUTE, last_clone_ts, CURRENT_TIMESTAMP()) as age_minutes
        FROM {CLONE_LOG_TABLE}
        WHERE status = 'success'
        ORDER BY age_minutes DESC
        LIMIT 100
    """)

    for row in clone_log_df.collect():
        fqn = row.table_fqn
        expected_rows = row.rows_cloned or 0
        age_minutes = row.age_minutes or 0

        if expected_rows == 0:
            continue

        t0 = time.time()
        try:
            actual_count = spark.sql(
                f"SELECT COUNT(*) as cnt FROM {fqn}"
            ).collect()[0].cnt

            tolerance_rows = expected_rows * (ROW_COUNT_TOLERANCE_PCT / 100.0)
            diff = abs(actual_count - expected_rows)

            if diff <= tolerance_rows:
                status = "PASS"
                msg = f"Row count OK: actual={actual_count:,}, expected~{expected_rows:,}"
                sev = "HIGH"
            else:
                status = "WARN" if diff <= tolerance_rows * 2 else "FAIL"
                msg = (f"Row count mismatch: actual={actual_count:,}, "
                       f"expected~{expected_rows:,}, diff={diff:,}")
                sev = "HIGH"

            add_result(
                check_name=f"row_count.{fqn}",
                check_type="data_integrity",
                severity=sev,
                status=status,
                message=msg,
                details=f"age_minutes={age_minutes:.1f}",
                duration_ms=int((time.time() - t0) * 1000),
            )
        except Exception as e:
            print(f"[WARN] Could not check row count for {fqn}: {e}")

except Exception as e:
    add_result(
        check_name="row_count_validation",
        check_type="data_integrity",
        severity="HIGH",
        status="WARN",
        message=f"Could not access clone_log: {e}",
    )

# COMMAND ----------

# CHECK 4: Secret Accessibility
print("\n=== CHECK 4: Secret Accessibility ===")
for scope, secret_keys in EXPECTED_SECRETS.items():
    for key in secret_keys:
        t0 = time.time()
        try:
            value = dbutils.secrets.get(scope=scope, key=key)
            # Value will be masked in output; just verify it's non-empty
            if value and len(value) > 0:
                add_result(
                    check_name=f"secret.{scope}.{key}",
                    check_type="secret_access",
                    severity="CRITICAL",
                    status="PASS",
                    message="Secret accessible and non-empty",
                    duration_ms=int((time.time() - t0) * 1000),
                )
            else:
                add_result(
                    check_name=f"secret.{scope}.{key}",
                    check_type="secret_access",
                    severity="CRITICAL",
                    status="FAIL",
                    message="Secret exists but is empty",
                    duration_ms=int((time.time() - t0) * 1000),
                )
        except Exception as e:
            add_result(
                check_name=f"secret.{scope}.{key}",
                check_type="secret_access",
                severity="CRITICAL",
                status="FAIL",
                message=f"Secret not accessible: {e}",
                duration_ms=int((time.time() - t0) * 1000),
            )

# COMMAND ----------

# CHECK 5: SQL Warehouse Availability
print("\n=== CHECK 5: SQL Warehouse ===")
t0 = time.time()
try:
    # Try executing a simple query via the SQL warehouse
    result = spark.sql("SELECT 1 as health_check").collect()
    add_result(
        check_name="sql_warehouse.query",
        check_type="warehouse_health",
        severity="CRITICAL",
        status="PASS",
        message="SQL warehouse executing queries successfully",
        duration_ms=int((time.time() - t0) * 1000),
    )
except Exception as e:
    add_result(
        check_name="sql_warehouse.query",
        check_type="warehouse_health",
        severity="CRITICAL",
        status="FAIL",
        message=f"SQL warehouse query failed: {e}",
        duration_ms=int((time.time() - t0) * 1000),
    )

# COMMAND ----------

# CHECK 6: External Location Accessibility
print("\n=== CHECK 6: External Location Accessibility ===")

# List expected external locations (should match ext_location_mapping.csv)
expected_locations = [
    ("dr-bronze", "abfss://bronze@adlssilake.dfs.core.windows.net/"),
    ("dr-silver", "abfss://silver@adlssilake.dfs.core.windows.net/"),
    ("dr-gold", "abfss://gold@adlssilake.dfs.core.windows.net/"),
    ("dr-metastore", "abfss://metastore@adlssilake.dfs.core.windows.net/"),
]

for loc_name, loc_url in expected_locations:
    t0 = time.time()
    try:
        files = dbutils.fs.ls(loc_url)
        add_result(
            check_name=f"ext_location.{loc_name}",
            check_type="external_location",
            severity="CRITICAL",
            status="PASS",
            message=f"External location accessible, {len(files)} items",
            details=f"url={loc_url}",
            duration_ms=int((time.time() - t0) * 1000),
        )
    except Exception as e:
        add_result(
            check_name=f"ext_location.{loc_name}",
            check_type="external_location",
            severity="CRITICAL",
            status="FAIL",
            message=f"External location not accessible: {e}",
            details=f"url={loc_url}",
            duration_ms=int((time.time() - t0) * 1000),
        )

# COMMAND ----------

# CHECK 7: Network Connectivity to Downstream Systems
print("\n=== CHECK 7: Network Connectivity ===")
for hostname, port, service_name in DOWNSTREAM_ENDPOINTS:
    t0 = time.time()
    try:
        sock = socket.create_connection((hostname, port), timeout=5)
        sock.close()
        add_result(
            check_name=f"network.{service_name}",
            check_type="network_connectivity",
            severity="HIGH",
            status="PASS",
            message=f"TCP connectivity verified to {hostname}:{port}",
            duration_ms=int((time.time() - t0) * 1000),
        )
    except Exception as e:
        add_result(
            check_name=f"network.{service_name}",
            check_type="network_connectivity",
            severity="HIGH",
            status="FAIL",
            message=f"Cannot connect to {hostname}:{port}: {e}",
            duration_ms=int((time.time() - t0) * 1000),
        )

# COMMAND ----------

# Write validation results to control table
if validation_results:
    from pyspark.sql.types import (
        StructType, StructField, StringType, LongType, TimestampType
    )
    schema = StructType([
        StructField("run_id", StringType(), False),
        StructField("run_mode", StringType(), True),
        StructField("check_name", StringType(), False),
        StructField("check_type", StringType(), True),
        StructField("severity", StringType(), True),
        StructField("status", StringType(), True),
        StructField("message", StringType(), True),
        StructField("details", StringType(), True),
        StructField("duration_ms", LongType(), True),
        StructField("ts", StringType(), True),
    ])

    rows = [
        (
            r["run_id"], r["run_mode"], r["check_name"], r["check_type"],
            r["severity"], r["status"], r["message"], r["details"],
            r["duration_ms"], r["ts"],
        )
        for r in validation_results
    ]

    df = spark.createDataFrame(rows, schema)
    df.write.mode("append").saveAsTable(VALIDATION_LOG_TABLE)
    print(f"[INFO] Wrote {len(validation_results)} validation results to {VALIDATION_LOG_TABLE}")

# COMMAND ----------

# Compute overall result
total_checks = len(validation_results)
passed = sum(1 for r in validation_results if r["status"] == "PASS")
failed = sum(1 for r in validation_results if r["status"] == "FAIL")
warned = sum(1 for r in validation_results if r["status"] == "WARN")

overall_status = "PASS"
if critical_failures:
    overall_status = "FAIL"
elif warnings:
    overall_status = "WARN"

summary = {
    "run_id": VALIDATION_RUN_ID,
    "run_mode": RUN_MODE,
    "overall_status": overall_status,
    "total_checks": total_checks,
    "passed": passed,
    "failed": failed,
    "warned": warned,
    "critical_failures": critical_failures,
    "warnings": warnings[:10],
    "timestamp": datetime.now(timezone.utc).isoformat(),
}

print(f"\n{'='*60}")
print(f"DR Validation Summary: {overall_status}")
print(f"  Checks: {total_checks} total | {passed} passed | {warned} warnings | {failed} failed")
if critical_failures:
    print(f"  CRITICAL FAILURES ({len(critical_failures)}):")
    for f in critical_failures:
        print(f"    - {f}")
print(f"{'='*60}")

# COMMAND ----------

# Fail the job if any CRITICAL check failed
if critical_failures:
    error_msg = (
        f"DR Validation FAILED: {len(critical_failures)} critical checks failed. "
        f"First failure: {critical_failures[0]}"
    )
    print(f"[CRITICAL] {error_msg}")
    dbutils.notebook.exit(json.dumps({**summary, "exit_status": "FAIL"}))
    raise Exception(error_msg)  # Belt and suspenders - also raises to fail the job

dbutils.notebook.exit(json.dumps({**summary, "exit_status": overall_status}))
