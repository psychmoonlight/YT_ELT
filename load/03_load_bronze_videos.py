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

# DBTITLE 1,Load new video files to Bronze (append-only history)
from pyspark.sql.functions import lit, col, to_timestamp, md5, concat_ws, coalesce
from delta.tables import DeltaTable
import os

# ═════════════════════════════════════════════════════════════════════
# CONFIG
# ═════════════════════════════════════════════════════════════════════
current_user = spark.sql("SELECT current_user()").collect()[0][0]
data_dir = f"/Workspace/Users/{current_user}/YT_ELT/data/videos/"
target_table = "yt_bronze.videos"

# Get all JSON files and extract run_id from the latest file
all_files = dbutils.fs.ls(data_dir)
json_files = [f.path for f in all_files if f.path.endswith(".json")]

if not json_files:
    print("No JSON files found")
    dbutils.notebook.exit("No files to process")

log_event(run_id, "load_bronze_videos", "STARTED", f"Loading videos from {data_dir}")

try:
    # ═════════════════════════════════════════════════════════════════════
    # STEP 1: Find new JSON files (not yet processed)
    # ═════════════════════════════════════════════════════════════════════
    print(f"Found {len(json_files)} JSON files in {data_dir}")
    
    # Check which files already exist in Bronze
    try:
        ingested_files = spark.sql(f"SELECT DISTINCT source_file FROM {target_table}").collect()
        ingested_set = {row.source_file for row in ingested_files}
        print(f"Already ingested: {len(ingested_set)} files")
    except Exception:
        ingested_set = set()
        print("Target table is empty or doesn't exist yet")
    
    new_files = [f for f in json_files if os.path.basename(f) not in ingested_set]
    
    if not new_files:
        log_event(run_id, "load_bronze_videos", "SKIPPED", "No new files to process")
        print("\nNo new files to process")
        dbutils.notebook.exit("No new files")
    
    print(f"\nProcessing {len(new_files)} new file(s)...\n")
    
    # ═════════════════════════════════════════════════════════════════════
    # STEP 2: Load each new file and detect changes
    # ═════════════════════════════════════════════════════════════════════
    total_rows_appended = 0
    total_rows_skipped = 0
    channels_with_no_videos = 0
    
    for file_path in new_files:
        source_file_current = os.path.basename(file_path)
        print(f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
        print(f"Processing: {source_file_current}")
        
        # ─────────────────────────────────────────────
        # 2.1 Read JSON and prepare columns
        # ─────────────────────────────────────────────
        incoming_df = spark.read.option("multiline", "true").json(file_path)
        
        incoming_df = incoming_df.select(
            col("video_id"),
            col("channel_id"),
            col("title"),
            col("duration"),
            coalesce(col("view_count").cast("bigint"), lit(0)).alias("view_count"),
            coalesce(col("like_count").cast("bigint"), lit(0)).alias("like_count"),
            coalesce(col("comment_count").cast("bigint"), lit(0)).alias("comment_count"),
            to_timestamp("published_at").alias("published_at"),
            to_timestamp("ingested_at").alias("ingested_at"),
            lit(source_file_current).alias("source_file")
        )
        
        incoming_count = incoming_df.count()
        print(f"   Loaded {incoming_count} videos from file")
        
        # ─────────────────────────────────────────────
        # 2.2 Change detection: compare with latest state
        # ─────────────────────────────────────────────
        if spark.catalog.tableExists(target_table):
            # Get latest state with computed hash (not stored, just for comparison)
            latest_state = spark.sql(f"""
                SELECT 
                    video_id,
                    channel_id,
                    MD5(CONCAT_WS('|', title, duration, 
                                  CAST(view_count AS STRING),
                                  CAST(like_count AS STRING),
                                  CAST(comment_count AS STRING))) as content_hash
                FROM (
                    SELECT *,
                           ROW_NUMBER() OVER (PARTITION BY video_id, channel_id 
                                             ORDER BY ingested_at DESC) as rn
                    FROM {target_table}
                )
                WHERE rn = 1
            """)
            
            # Add temporary hash to incoming data for comparison
            incoming_with_hash = incoming_df.withColumn(
                "content_hash",
                md5(concat_ws("|", 
                    col("title"),
                    col("duration"),
                    col("view_count").cast("string"),
                    col("like_count").cast("string"),
                    col("comment_count").cast("string")
                ))
            )
            
            # Find videos that are NEW or CHANGED
            changed_df = incoming_with_hash.alias("new").join(
                latest_state.alias("old"),
                ["video_id", "channel_id"],
                "left"
            ).filter(
                # Video is new (not in Bronze)
                col("old.video_id").isNull() |
                # OR hash is different (something changed)
                (col("new.content_hash") != col("old.content_hash"))
            ).select(
                # Drop the temporary hash - don't save it to table
                "new.video_id",
                "new.channel_id",
                "new.title",
                "new.duration",
                "new.view_count",
                "new.like_count",
                "new.comment_count",
                "new.published_at",
                "new.ingested_at",
                "new.source_file"
            )
            
        else:
            # First run → all videos are new
            changed_df = incoming_df
        
        changed_count = changed_df.count()
        
        # ─────────────────────────────────────────────
        # 2.3 Append changed/new rows to Bronze
        # ─────────────────────────────────────────────
        if changed_count > 0:
            changed_df.write.mode("append").saveAsTable(target_table)
            print(f"   Appended {changed_count} new/changed rows")
            print(f"   Skipped {incoming_count - changed_count} unchanged rows")
            total_rows_appended += changed_count
            total_rows_skipped += (incoming_count - changed_count)
        else:
            print(f"   No changes detected, skipped all {incoming_count} rows")
            total_rows_skipped += incoming_count
    
    print(f"\n" + "═" * 45)
    print(f"Successfully processed {len(new_files)} file(s)")
    print(f"═" * 45)
    
    # Log completion with metrics
    log_event(run_id, "load_bronze_videos", "COMPLETED",
              f"{total_rows_appended} videos, {total_rows_skipped} unchanged, {channels_with_no_videos} null placeholders",
              rows_affected=total_rows_appended)
    
    # Set task values for downstream tasks
    dbutils.jobs.taskValues.set(key="videos_ingested", value=total_rows_appended)
    dbutils.jobs.taskValues.set(key="channels_with_no_videos", value=channels_with_no_videos)
    
except Exception as e:
    log_and_raise(run_id, "load_bronze_videos", e)

# COMMAND ----------

