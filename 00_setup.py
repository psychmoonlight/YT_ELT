# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # 00_setup.py
# MAGIC **Purpose:** Self-bootstrapping setup for YT_ELT pipeline.
# MAGIC - Reads DDL filenames from `ddl_model/` to know what schemas/tables are expected
# MAGIC - Checks if each schema/table already exists in Databricks
# MAGIC - If missing → reads and executes the corresponding `.sql` file
# MAGIC - If exists  → skips silently
# MAGIC - Pipeline always moves forward after this notebook

# COMMAND ----------

# ── Imports ────────────────────────────────────────────────────────────────────
import os
from datetime import datetime
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

# ── Generate run_id (CHANGE 1) ────────────────────────────────────────────────
try:
    max_run = spark.sql("""
        SELECT COALESCE(MAX(CAST(run_id AS INT)), 0)
        FROM yt_silver.pipeline_events
    """).collect()[0][0]
    run_id = str(max_run + 1).zfill(2)
except Exception:
    run_id = "01"

dbutils.jobs.taskValues.set(key="run_id", value=run_id)
print(f"[RUN ID] {run_id}")

# COMMAND ----------
current_user = spark.sql("SELECT current_user()").collect()[0][0]
# ── Config: DDL folder paths ───────────────────────────────────────────────────
# Adjust this base path to match your Databricks workspace file path
DDL_BASE_PATH = f"/Workspace/Users/{current_user}/YT_ELT/ddl_model"
LOG_DIR = f"/Workspace/Users/{current_user}/YT_ELT/logs"
ERROR_LOG_FILE = f"{LOG_DIR}/errors.txt"

SCHEMA_DIR = f"{DDL_BASE_PATH}/schemas"
TABLE_DIR  = f"{DDL_BASE_PATH}/tables"

# Create log directory if it doesn't exist
os.makedirs(LOG_DIR, exist_ok=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 — Utility: Error Logging

# COMMAND ----------

# Import logger
from datetime import datetime
import sys
sys.path.append(f"/Workspace/Users/{current_user}/YT_ELT/utils")
from logger_module import log_event

# Log setup start
log_event(run_id, "setup", "STARTED", "Bootstrap starting")

def log_error(error_type: str, message: str, exception: Exception = None):
    """
    Log errors to the error log file with timestamp.
    error_type: Type of error (e.g., 'DIRECTORY_CHECK', 'DDL_EXECUTION')
    message: Error message
    exception: Optional exception object
    """
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    error_msg = f"[{timestamp}] [{error_type}] {message}"
    if exception:
        error_msg += f" | Exception: {str(exception)}"
    
    try:
        with open(ERROR_LOG_FILE, "a") as f:
            f.write(error_msg + "\n")
        print(f"  ERROR LOGGED: {error_msg}")
    except Exception as e:
        print(f"  FAILED TO LOG ERROR: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 — Utility: Read SQL file from workspace

# COMMAND ----------

def read_sql_file(filepath: str) -> str:
    """
    Read a .sql file from the Databricks workspace.
    Returns the SQL string content.
    """
    try:
        with open(filepath, "r") as f:
            return f.read()
    except Exception as e:
        log_error("FILE_READ", f"Failed to read file: {filepath}", e)
        raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 — Utility: Check if schema exists

# COMMAND ----------

def schema_exists(schema_name: str) -> bool:
    """
    Check if a database/schema already exists in Databricks.
    schema_name: e.g. 'yt_bronze' or 'yt_silver'
    """
    existing = [row.databaseName for row in spark.sql("SHOW DATABASES").collect()]
    return schema_name in existing

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 — Utility: Check if table exists

# COMMAND ----------

def table_exists(schema_name: str, table_name: str) -> bool:
    """
    Check if a table exists within a given schema.
    schema_name : e.g. 'yt_bronze'
    table_name  : e.g. 'channels'
    """
    try:
        existing = [row.tableName for row in spark.sql(f"SHOW TABLES IN {schema_name}").collect()]
        return table_name in existing
    except Exception:
        # Schema doesn't exist yet — table can't exist either
        return False

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 — Process Schema Files
# MAGIC **Filename convention:** `yt_bronze.sql` → schema name = `yt_bronze`

# COMMAND ----------

print("=" * 60)
print("STEP 1: Checking schemas")
print("=" * 60)

try:
    # Check if directory exists
    if not os.path.exists(SCHEMA_DIR):
        error_msg = f"Schema directory not found: {SCHEMA_DIR}"
        log_error("DIRECTORY_CHECK", error_msg)
        raise FileNotFoundError(error_msg)
    
    schema_files = [f for f in os.listdir(SCHEMA_DIR) if f.endswith(".sql")]
    
    for filename in schema_files:
        try:
            # Derive schema name from filename
            # e.g. yt_bronze.sql → yt_bronze
            schema_name = filename.replace(".sql", "")
    
            if schema_exists(schema_name):
                print(f"  SKIP   — schema '{schema_name}' already exists")
            else:
                print(f"  CREATE — schema '{schema_name}' not found, running DDL...")
                sql = read_sql_file(f"{SCHEMA_DIR}/{filename}")
                spark.sql(sql)
                print(f"  DONE   — schema '{schema_name}' created")
        except Exception as e:
            log_error("SCHEMA_CREATION", f"Failed to create schema '{schema_name}' from file '{filename}'", e)
            print(f"  FAILED — schema '{schema_name}': {str(e)}")
            raise
except Exception as e:
    log_error("SCHEMA_PROCESSING", "Failed during schema processing", e)
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6 — Process Table Files
# MAGIC **Filename convention:** `yt_bronze.channels.sql` → schema = `yt_bronze`, table = `channels`

# COMMAND ----------

print("=" * 60)
print("STEP 2: Checking tables")
print("=" * 60)

try:
    # Check if directory exists
    if not os.path.exists(TABLE_DIR):
        error_msg = f"Table directory not found: {TABLE_DIR}"
        log_error("DIRECTORY_CHECK", error_msg)
        raise FileNotFoundError(error_msg)
    
    table_files = [f for f in os.listdir(TABLE_DIR) if f.endswith(".sql")]
    
    for filename in table_files:
        try:
            # Derive schema and table name from filename
            # e.g. yt_bronze.channels.sql → schema = yt_bronze, table = channels
            parts       = filename.replace(".sql", "").split(".")
            schema_name = parts[0]   # yt_bronze
            table_name  = parts[1]   # channels
    
            if table_exists(schema_name, table_name):
                print(f"  SKIP   — table '{schema_name}.{table_name}' already exists")
            else:
                print(f"  CREATE — table '{schema_name}.{table_name}' not found, running DDL...")
                sql = read_sql_file(f"{TABLE_DIR}/{filename}")
                spark.sql(sql)
                print(f"  DONE   — table '{schema_name}.{table_name}' created")
        except Exception as e:
            log_error("TABLE_CREATION", f"Failed to create table '{schema_name}.{table_name}' from file '{filename}'", e)
            print(f"  FAILED — table '{schema_name}.{table_name}': {str(e)}")
            raise
except Exception as e:
    log_error("TABLE_PROCESSING", "Failed during table processing", e)
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7 — Final Verification: Show all schemas and tables

# COMMAND ----------

print("=" * 60)
print("STEP 3: Final verification")
print("=" * 60)

target_schemas = ["yt_bronze", "yt_silver"]

try:
    for schema in target_schemas:
        if schema_exists(schema):
            tables = [row.tableName for row in spark.sql(f"SHOW TABLES IN {schema}").collect()]
            print(f"\n  {schema}/")
            for t in tables:
                print(f"      └── {t}")
        else:
            error_msg = f"Schema '{schema}' missing after setup, check DDL files"
            log_error("VERIFICATION", error_msg)
            print(f"\n  MISSING — {schema} — schema missing after setup, check DDL files")
except Exception as e:
    log_error("VERIFICATION", "Failed during final verification", e)
    print(f"  FAILED — Final verification failed: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 8 — Pass setup status to downstream tasks

# COMMAND ----------

# Push status to Databricks Workflow taskValues
# Downstream tasks can read this to confirm setup completed
try:
    dbutils.jobs.taskValues.set(key="setup_status", value="SUCCESS")
    dbutils.jobs.taskValues.set(key="setup_completed_at", value=str(spark.sql("SELECT current_timestamp()").collect()[0][0]))
    
    # Count schemas and tables
    schema_count = len([f for f in os.listdir(SCHEMA_DIR) if f.endswith(".sql")])
    table_count = len([f for f in os.listdir(TABLE_DIR) if f.endswith(".sql")])
    
    log_event(run_id, "setup", "COMPLETED", f"{schema_count} schemas, {table_count} tables ready")
    
    print("\n" + "=" * 60)
    print("00_setup.py COMPLETE — pipeline ready to proceed")
    print("=" * 60)
except Exception as e:
    log_error("TASK_VALUES", "Failed to set task values", e)
    print(f"\nWARNING: Failed to set task values: {str(e)}")
    print("Setup completed but task values not set")

# COMMAND ----------

