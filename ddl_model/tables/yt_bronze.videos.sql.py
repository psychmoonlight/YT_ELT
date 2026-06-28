# Databricks notebook source
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- 2. bronze.videos
# MAGIC -- PURPOSE : Append only raw video stats
# MAGIC -- STRATEGY: Append only when stats change (change detection)
# MAGIC --           New video     → INSERT
# MAGIC --           Stats changed → INSERT new row (old row kept)
# MAGIC --           Video deleted → do nothing (history preserved)
# MAGIC -- ============================================================
# MAGIC CREATE TABLE IF NOT EXISTS yt_bronze.videos (
# MAGIC     ingestion_id        BIGINT      GENERATED ALWAYS AS IDENTITY,   -- surrogate key, auto increment
# MAGIC     video_id            STRING      NOT NULL ,                        -- YouTube video ID e.g. dQw4w9WgXcQ
# MAGIC     channel_id          STRING      NOT NULL,                        -- YouTube channel ID
# MAGIC     title               STRING,                                      -- raw title from API
# MAGIC     view_count          BIGINT,                                      -- raw from API
# MAGIC     like_count          BIGINT,                                      -- raw from API
# MAGIC     comment_count       BIGINT,                                      -- raw from API
# MAGIC     duration            STRING,                                      -- raw ISO 8601 e.g. PT12M34S
# MAGIC     published_at        TIMESTAMP,                                   -- when video was published
# MAGIC     ingested_at         TIMESTAMP   ,      -- when we pulled from API
# MAGIC     source_file         STRING                                          --from which json 
# MAGIC )
# MAGIC USING DELTA
# MAGIC TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')
# MAGIC COMMENT 'Raw video stats - append only when stats change between runs';

# COMMAND ----------

# MAGIC %sql
# MAGIC drop   TABLE yt_bronze.videos;

# COMMAND ----------

