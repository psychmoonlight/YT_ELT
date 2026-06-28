# Databricks notebook source
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- 1. bronze.channels
# MAGIC -- PURPOSE : Append only raw channel metadata
# MAGIC -- STRATEGY: Always append every run (small data ~5 rows)
# MAGIC -- ============================================================
# MAGIC CREATE TABLE IF NOT EXISTS yt_bronze.channels (
# MAGIC     ingestion_id        BIGINT      GENERATED ALWAYS AS IDENTITY,   -- surrogate key, auto increment
# MAGIC     channel_id          STRING      NOT NULL,                        -- YouTube channel ID e.g. UCX6OQ3DkcsbYNE6H8uQQuVA
# MAGIC     channel_name        STRING,                                      -- display name e.g. "NASA"
# MAGIC     handle              STRING,                                      -- @handle e.g. "@NASA"
# MAGIC     subscriber_count    BIGINT,                                      -- raw from API
# MAGIC     total_view_count    BIGINT,                                      -- raw from API
# MAGIC     video_count         INT,                                         -- raw from API
# MAGIC     channel_created_at  TIMESTAMP,                                   -- when YouTube channel was created
# MAGIC     ingested_at         TIMESTAMP,     -- when we pulled from API
# MAGIC     source_file         STRING                                          --from which json 
# MAGIC )
# MAGIC USING DELTA
# MAGIC TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')
# MAGIC COMMENT 'Raw channel metadata - one row appended per channel per run';
# MAGIC