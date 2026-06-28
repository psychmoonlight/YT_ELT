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

log_event(run_id, "transform_silver_videos", "STARTED", "Running MERGE into yt_silver.videos")

# COMMAND ----------

# DBTITLE 1,Step 1-3: Deduplicate, Quarantine, Clean
# MAGIC %sql
# MAGIC -- Step 1: Deduplicate - Get latest record for each video_id by ingested_at
# MAGIC WITH bronze_deduplicated AS (
# MAGIC   SELECT 
# MAGIC     video_id,
# MAGIC     channel_id,
# MAGIC     title,
# MAGIC     view_count,
# MAGIC     like_count,
# MAGIC     comment_count,
# MAGIC     duration,
# MAGIC     published_at,
# MAGIC     ingested_at,
# MAGIC     ROW_NUMBER() OVER (PARTITION BY video_id ORDER BY ingested_at DESC) AS rn
# MAGIC   FROM yt_bronze.videos
# MAGIC ),
# MAGIC
# MAGIC bronze_latest AS (
# MAGIC   SELECT 
# MAGIC     video_id,
# MAGIC     channel_id,
# MAGIC     title,
# MAGIC     view_count,
# MAGIC     like_count,
# MAGIC     comment_count,
# MAGIC     duration,
# MAGIC     published_at,
# MAGIC     ingested_at
# MAGIC   FROM bronze_deduplicated
# MAGIC   WHERE rn = 1
# MAGIC ),
# MAGIC
# MAGIC -- Step 2: Quarantine invalid rows
# MAGIC quarantined AS (
# MAGIC   SELECT 
# MAGIC     video_id,
# MAGIC     channel_id,
# MAGIC     title,
# MAGIC     view_count,
# MAGIC     like_count,
# MAGIC     comment_count,
# MAGIC     duration,
# MAGIC     published_at,
# MAGIC     ingested_at,
# MAGIC     CASE
# MAGIC       WHEN video_id IS NULL THEN 'null video_id'
# MAGIC       WHEN channel_id IS NULL THEN 'null channel_id'
# MAGIC       WHEN TRIM(title) IS NULL OR TRIM(title) = '' THEN 'null or empty title'
# MAGIC       WHEN view_count < 0 THEN 'negative view_count'
# MAGIC       WHEN like_count < 0 THEN 'negative like_count'
# MAGIC       WHEN comment_count < 0 THEN 'negative comment_count'
# MAGIC       -- duration is STRING (ISO 8601 format), no numeric validation needed
# MAGIC       ELSE NULL
# MAGIC     END AS rejection_reason
# MAGIC   FROM bronze_latest
# MAGIC ),
# MAGIC
# MAGIC -- Step 3: Clean valid rows only
# MAGIC cleaned_bronze AS (
# MAGIC   SELECT 
# MAGIC     video_id,
# MAGIC     channel_id,
# MAGIC     TRIM(REGEXP_REPLACE(title, '[\\x00-\\x1F]', '')) AS title,
# MAGIC     view_count,
# MAGIC     like_count,
# MAGIC     comment_count,
# MAGIC     -- Convert ISO 8601 duration (PT9M1S) to seconds
# MAGIC     COALESCE(
# MAGIC       TRY_CAST(NULLIF(REGEXP_EXTRACT(duration, 'PT(\\d+)H', 1), '') AS INT), 0) * 3600 +
# MAGIC       COALESCE(TRY_CAST(NULLIF(REGEXP_EXTRACT(duration, '(\\d+)M', 1), '') AS INT), 0) * 60 +
# MAGIC       COALESCE(TRY_CAST(NULLIF(REGEXP_EXTRACT(duration, '(\\d+)S', 1), '') AS INT), 0)
# MAGIC     AS duration_seconds,
# MAGIC     published_at,
# MAGIC     ingested_at
# MAGIC   FROM quarantined
# MAGIC   WHERE rejection_reason IS NULL
# MAGIC )
# MAGIC
# MAGIC -- Step 4: Merge into Silver
# MAGIC MERGE INTO yt_silver.videos AS target
# MAGIC USING cleaned_bronze AS source
# MAGIC ON target.video_id = source.video_id
# MAGIC
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     title = source.title,
# MAGIC     view_count = source.view_count,
# MAGIC     like_count = source.like_count,
# MAGIC     comment_count = source.comment_count,
# MAGIC     is_deleted = FALSE,
# MAGIC     deleted_at = NULL,
# MAGIC     last_updated_at = source.ingested_at
# MAGIC
# MAGIC WHEN NOT MATCHED THEN
# MAGIC   INSERT (
# MAGIC     video_id,
# MAGIC     channel_id,
# MAGIC     title,
# MAGIC     view_count,
# MAGIC     like_count,
# MAGIC     comment_count,
# MAGIC     duration_seconds,
# MAGIC     published_at,
# MAGIC     is_deleted,
# MAGIC     deleted_at,
# MAGIC     first_seen_at,
# MAGIC     last_updated_at
# MAGIC   )
# MAGIC   VALUES (
# MAGIC     source.video_id,
# MAGIC     source.channel_id,
# MAGIC     source.title,
# MAGIC     source.view_count,
# MAGIC     source.like_count,
# MAGIC     source.comment_count,
# MAGIC     source.duration_seconds,
# MAGIC     source.published_at,
# MAGIC     FALSE,
# MAGIC     NULL,
# MAGIC     source.ingested_at,
# MAGIC     source.ingested_at
# MAGIC   );

# COMMAND ----------

# DBTITLE 1,Step 5: Scoped Soft Delete
# MAGIC %sql
# MAGIC -- Step 5: Scoped soft delete (per channel_id)
# MAGIC -- Mark videos as deleted if they exist in Silver but not in latest Bronze snapshot
# MAGIC WITH latest_bronze_videos AS (
# MAGIC   SELECT DISTINCT
# MAGIC     channel_id,
# MAGIC     video_id
# MAGIC   FROM (
# MAGIC     SELECT 
# MAGIC       channel_id,
# MAGIC       video_id,
# MAGIC       ROW_NUMBER() OVER (PARTITION BY video_id ORDER BY ingested_at DESC) AS rn
# MAGIC     FROM yt_bronze.videos
# MAGIC   )
# MAGIC   WHERE rn = 1
# MAGIC ),
# MAGIC
# MAGIC active_channels AS (
# MAGIC   SELECT DISTINCT channel_id
# MAGIC   FROM latest_bronze_videos
# MAGIC )
# MAGIC
# MAGIC UPDATE yt_silver.videos
# MAGIC SET 
# MAGIC   is_deleted = TRUE,
# MAGIC   deleted_at = CURRENT_TIMESTAMP
# MAGIC WHERE is_deleted = FALSE
# MAGIC   AND channel_id IN (SELECT channel_id FROM active_channels)
# MAGIC   AND video_id NOT IN (SELECT video_id FROM latest_bronze_videos);

# COMMAND ----------

# DBTITLE 1,Capture results and log completion
# ═══════════════════════════════════════════════════════════════
try:
    # Log completion (exact metrics not available from separate cells in job execution)
    log_event(run_id, "transform_silver_videos", "COMPLETED",
              "MERGE into yt_silver.videos completed",
              rows_affected=None)
    
    print(f"✅ Transform completed")
    
    # Set task values for downstream tasks
    dbutils.jobs.taskValues.set(key="run_id", value=run_id)
    
except Exception as e:
    log_and_raise(run_id, "transform_silver_videos", e)