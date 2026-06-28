# Databricks notebook source
# DBTITLE 1,Import logger and read run_id
# ═══════════════════════════════════════════════════════════════
# LOGGING SETUP
# ═══════════════════════════════════════════════════════════════

import sys

# Add logger module to path (portable across users)
username = dbutils.notebook.entry_point.getDbutils().notebook().getContext().userName().get()
sys.path.append(f"/Workspace/Users/{username}/YT_ELT/utils")

# Import logger functions
from logger_module import log_event, log_and_raise, get_run_id, init_logging

# Initialize logging
init_logging()

# Read run_id from setup task (CHANGE 1)
run_id = dbutils.jobs.taskValues.get(
    taskKey="setup",
    key="run_id",
    default="01"
)

# COMMAND ----------

# DBTITLE 1,Load channels with deduplication
from pyspark.sql.functions import lit, col, to_timestamp
import os

# ─────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────
current_user = spark.sql("SELECT current_user()").collect()[0][0]
data_dir = f"/Workspace/Users/{current_user}/YT_ELT/data/channels/"
target_table = "yt_bronze.channels"

# Get all JSON files and extract run_id from the latest file
all_files = dbutils.fs.ls(data_dir)
json_files = [f.path for f in all_files if f.path.endswith(".json")]

if not json_files:
    print("No JSON files found")
    dbutils.notebook.exit("No files to process")

log_event(run_id, "load_bronze_channels", "STARTED", f"Loading channels from {data_dir}")

try:
    # ─────────────────────────────────────────────
    # GET ALREADY-INGESTED FILES
    # ─────────────────────────────────────────────
    print(f"Found {len(json_files)} JSON files in {data_dir}")
    
    try:
        ingested_files = spark.sql(f"SELECT DISTINCT source_file FROM {target_table}").collect()
        ingested_set = {row.source_file for row in ingested_files}
        print(f"Already ingested: {len(ingested_set)} files")
    except Exception:
        ingested_set = set()
        print("Target table empty or doesn't exist - will ingest all files")
    
    # ─────────────────────────────────────────────
    # FILTER TO NEW FILES ONLY
    # ─────────────────────────────────────────────
    new_files = [f for f in json_files if os.path.basename(f) not in ingested_set]
    
    if not new_files:
        log_event(run_id, "load_bronze_channels", "SKIPPED", "No new files to ingest")
        print("⚠️  No new files to ingest")
    else:
        print(f"Processing {len(new_files)} new files...")
        total_rows = 0
        
        # ─────────────────────────────────────────────
        # INGEST EACH NEW FILE
        # ─────────────────────────────────────────────
        for file_path in new_files:
            source_file = os.path.basename(file_path)
            print(f"  → Loading: {source_file}")
            
            # Read JSON
            df = spark.read.option("multiline", "true").json(file_path)
            
            # Add source file column
            df = df.withColumn("source_file", lit(source_file))
            
            # Cast + Clean
            df = df.select(
                col("channel_id"),
                col("channel_name"),
                col("handle"),
                col("subscriber_count").cast("bigint"),
                col("total_view_count").cast("bigint"),
                col("video_count").cast("int"),
                to_timestamp("channel_created_at").alias("channel_created_at"),
                to_timestamp("ingested_at").alias("ingested_at"),
                col("source_file")
            )
            
            row_count = df.count()
            total_rows += row_count
            
            # Write to Delta table
            df.write.mode("append").saveAsTable(target_table)
            print(f"    Loaded {row_count} rows")
        
        log_event(run_id, "load_bronze_channels", "COMPLETED",
                  f"{len(new_files)} files ingested", rows_affected=total_rows)
        print(f"\n✅ Successfully ingested {len(new_files)} new files into {target_table}")
        
        # Set task values for downstream tasks
        dbutils.jobs.taskValues.set(key="channels_ingested", value=total_rows)
        
except Exception as e:
    log_and_raise(run_id, "load_bronze_channels", e)