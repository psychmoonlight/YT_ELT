# Databricks notebook source
# DBTITLE 1,Import logger and read run_id
# ═══════════════════════════════════════════════════════════════
# LOGGING SETUP
# ═══════════════════════════════════════════════════════════════

import sys
from datetime import datetime, timezone

# Add logger module to path (portable across users)
username = dbutils.notebook.entry_point.getDbutils().notebook().getContext().userName().get()
sys.path.append(f"/Workspace/Users/{username}/YT_ELT/utils")

# Import logger functions
from logger_module import log_event, log_and_raise, init_logging

# Initialize logging
init_logging()

# Read run_id from setup task (CHANGE 1)
run_id = dbutils.jobs.taskValues.get(
    taskKey="setup",
    key="run_id",
    default="01"
)

log_event(run_id, "transform_silver_channels", "STARTED", "Running MERGE into yt_silver.channels")

# COMMAND ----------

# DBTITLE 1,Transform Bronze to Silver Channels
# MAGIC %sql
# MAGIC -- Step 1: Deduplicate and Clean yt_bronze data
# MAGIC WITH yt_bronze_deduplicated AS (
# MAGIC   SELECT 
# MAGIC     channel_id,
# MAGIC     channel_name,
# MAGIC     handle,
# MAGIC     subscriber_count,
# MAGIC     total_view_count,
# MAGIC     video_count,
# MAGIC     CAST(channel_created_at AS TIMESTAMP) AS channel_created_at,
# MAGIC     CAST(ingested_at AS TIMESTAMP) AS ingested_at,
# MAGIC     ROW_NUMBER() OVER (PARTITION BY channel_id ORDER BY ingested_at DESC) AS rn
# MAGIC   FROM yt_bronze.channels
# MAGIC   WHERE channel_id IS NOT NULL
# MAGIC     AND subscriber_count >= 0
# MAGIC     AND video_count >= 0
# MAGIC ),
# MAGIC
# MAGIC cleaned_yt_bronze AS (
# MAGIC   SELECT 
# MAGIC     channel_id,
# MAGIC     channel_name,
# MAGIC     handle,
# MAGIC     subscriber_count,
# MAGIC     total_view_count,
# MAGIC     video_count,
# MAGIC     channel_created_at,
# MAGIC     ingested_at
# MAGIC   FROM yt_bronze_deduplicated
# MAGIC   WHERE rn = 1
# MAGIC )
# MAGIC
# MAGIC -- Step 2: Upsert into yt_silver
# MAGIC MERGE INTO yt_silver.channels AS target
# MAGIC USING cleaned_yt_bronze AS source
# MAGIC ON target.channel_id = source.channel_id
# MAGIC
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     channel_name = source.channel_name,
# MAGIC     handle = source.handle,
# MAGIC     subscriber_count = source.subscriber_count,
# MAGIC     total_view_count = source.total_view_count,
# MAGIC     video_count = source.video_count,
# MAGIC     last_updated_at = source.ingested_at,
# MAGIC     is_deleted = FALSE,
# MAGIC     deleted_at = NULL
# MAGIC
# MAGIC WHEN NOT MATCHED THEN
# MAGIC   INSERT (
# MAGIC     channel_id,
# MAGIC     channel_name,
# MAGIC     handle,
# MAGIC     subscriber_count,
# MAGIC     total_view_count,
# MAGIC     video_count,
# MAGIC     channel_created_at,
# MAGIC     is_deleted,
# MAGIC     deleted_at,
# MAGIC     first_seen_at,
# MAGIC     last_updated_at
# MAGIC   )
# MAGIC   VALUES (
# MAGIC     source.channel_id,
# MAGIC     source.channel_name,
# MAGIC     source.handle,
# MAGIC     source.subscriber_count,
# MAGIC     source.total_view_count,
# MAGIC     source.video_count,
# MAGIC     source.channel_created_at,
# MAGIC     FALSE,
# MAGIC     NULL,
# MAGIC     source.ingested_at,
# MAGIC     source.ingested_at
# MAGIC   );

# COMMAND ----------

# DBTITLE 1,Soft Delete Missing Channels
# MAGIC %sql
# MAGIC -- Step 3: Soft delete channels absent from yt_bronze
# MAGIC UPDATE yt_silver.channels
# MAGIC SET 
# MAGIC   is_deleted = TRUE,
# MAGIC   deleted_at = CURRENT_TIMESTAMP
# MAGIC WHERE is_deleted = FALSE
# MAGIC   AND channel_id NOT IN (
# MAGIC     SELECT DISTINCT channel_id 
# MAGIC     FROM yt_bronze.channels 
# MAGIC     WHERE channel_id IS NOT NULL
# MAGIC   );

# COMMAND ----------

# DBTITLE 1,Capture results and log completion
# ═══════════════════════════════════════════════════════════════
try:
    # Log completion (exact metrics not available from separate cells in job execution)
    log_event(run_id, "transform_silver_channels", "COMPLETED",
              "MERGE into yt_silver.channels completed",
              rows_affected=None)
    
    print(f"✅ Transform completed")
    
    # Set task values for downstream tasks
    dbutils.jobs.taskValues.set(key="run_id", value=run_id)
    
except Exception as e:
    log_and_raise(run_id, "transform_silver_channels", e)