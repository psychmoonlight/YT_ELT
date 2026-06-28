# Databricks notebook source
# DBTITLE 1,Create Silver Videos Table
# MAGIC  %sql
# MAGIC CREATE TABLE IF NOT EXISTS yt_silver.videos (
# MAGIC   video_id           STRING NOT NULL,
# MAGIC   channel_id         STRING NOT NULL,
# MAGIC   title              STRING NOT NULL,
# MAGIC   view_count         BIGINT DEFAULT 0,
# MAGIC   like_count         BIGINT DEFAULT 0,
# MAGIC   comment_count      BIGINT DEFAULT 0,
# MAGIC   duration_seconds   INTEGER,  -- Converted from ISO 8601 duration in Bronze
# MAGIC   published_at       TIMESTAMP,
# MAGIC   is_deleted         BOOLEAN DEFAULT FALSE,
# MAGIC   deleted_at         TIMESTAMP,
# MAGIC   first_seen_at      TIMESTAMP,
# MAGIC   last_updated_at    TIMESTAMP,
# MAGIC   CONSTRAINT pk_videos PRIMARY KEY (video_id) NOT ENFORCED,
# MAGIC   CONSTRAINT fk_videos_channel FOREIGN KEY (channel_id) REFERENCES yt_silver.channels(channel_id) NOT ENFORCED
# MAGIC )
# MAGIC USING DELTA
# MAGIC TBLPROPERTIES (
# MAGIC   'delta.enableChangeDataFeed' = 'true',
# MAGIC   'delta.feature.allowColumnDefaults' = 'supported'
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC select * From yt_silver.videos